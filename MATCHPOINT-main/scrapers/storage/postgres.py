import hashlib
import json
import os
from datetime import datetime, timezone
from decimal import Decimal
from typing import Iterable

import psycopg2
from psycopg2.extras import Json

from scrapers.models import Opportunity
from scrapers.utils.hashing import generate_content_hash
from scrapers.utils.invalid_records import InvalidRecord


CONTRACT_VERSION = "3.0.0"
HASH_VERSION = 1

VALID_COLLECTION_MODES = {"api", "html", "live"}
VALID_FAILURE_STAGES = {
    "extraction",
    "mapping",
    "validation",
    "identity",
    "ingestion",
}


def _json(value):
    """Adapt Python values to PostgreSQL JSONB safely."""
    return Json(
        value,
        dumps=lambda obj: json.dumps(
            obj,
            ensure_ascii=False,
            separators=(",", ":"),
            default=str,
        ),
    )


def _stable_hash(value: dict) -> str:
    serialized = json.dumps(
        value,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        default=str,
    )
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def _connect():
    required = ("POSTGRES_HOST", "POSTGRES_DB", "POSTGRES_USER", "POSTGRES_PASSWORD")
    missing = [name for name in required if not os.getenv(name)]
    if missing:
        raise RuntimeError(
            "Missing PostgreSQL environment variables: " + ", ".join(missing)
        )

    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
    )


def _opportunity_payload(opportunity: Opportunity) -> dict:
    return opportunity.model_dump(mode="json")


def _validate_opportunity(opportunity: Opportunity) -> None:
    if not opportunity.source_opportunity_id:
        raise ValueError("source_opportunity_id is required by the Bronze identity contract")
    if not opportunity.source_url:
        raise ValueError("source_url is required by bronze.source_listings")
    if not opportunity.title:
        raise ValueError("title is required by bronze.source_listings")


def _record_invalid(cursor, run_id: str, record: InvalidRecord) -> None:
    stage = record.error_type.lower().strip()
    if stage not in VALID_FAILURE_STAGES:
        stage = "validation"

    payload = record.raw_payload if isinstance(record.raw_payload, dict) else {}
    source_opportunity_id = payload.get("source_opportunity_id")
    source_url = record.source_url

    rejection_basis = {
        "source_name": str(record.source_name),
        "source_opportunity_id": source_opportunity_id,
        "source_url": source_url,
        "failure_stage": stage,
        "error_code": record.error_type,
        "error_message": record.error_message,
        "record_payload": payload,
    }
    rejection_hash = _stable_hash(rejection_basis)

    cursor.execute(
        """
        INSERT INTO bronze.invalid_records (
            collection_run_id,
            source_opportunity_id,
            source_url,
            failure_stage,
            error_code,
            error_message,
            error_details,
            record_payload,
            rejection_hash,
            observed_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (collection_run_id, rejection_hash) DO NOTHING
        """,
        (
            run_id,
            source_opportunity_id,
            source_url,
            stage,
            record.error_type[:500],
            record.error_message[:4000] or "Unspecified ingestion error",
            _json({"original_error_type": record.error_type}),
            _json(payload) if payload else None,
            rejection_hash,
            record.collected_at,
        ),
    )


def _insert_listing(cursor, opportunity, run_id, content_hash, identity_key):
    data = opportunity.model_dump(mode="python")
    cursor.execute(
        """
        INSERT INTO bronze.source_listings (
            source_name,
            source_opportunity_id,
            source_identity_key,
            source_url,
            title,
            organization,
            description,
            opportunity_type,
            location,
            work_modes,
            employment_types,
            categories,
            experience_level,
            experience_level_raw,
            experience_years_min,
            experience_years_max,
            education_level,
            required_skills,
            requirements,
            salary_min,
            salary_max,
            currency,
            salary_period,
            published_at,
            published_at_raw,
            published_at_precision,
            deadline,
            deadline_raw,
            deadline_precision,
            status,
            source_status_raw,
            collected_at,
            first_seen_at,
            last_seen_at,
            content_hash,
            hash_version,
            content_version,
            last_collection_run_id,
            raw_payload
        )
        VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, 1, %s, %s
        )
        RETURNING source_listing_id, content_version
        """,
        (
            data["source_name"], data["source_opportunity_id"], identity_key,
            data["source_url"], data["title"], data["organization"],
            data["description"], data["opportunity_type"], data["location"],
            _json(data["work_modes"]) if data["work_modes"] is not None else None,
            _json(data["employment_types"]) if data["employment_types"] is not None else None,
            _json(data["categories"]) if data["categories"] is not None else None,
            data["experience_level"], data["experience_level_raw"],
            data["experience_years_min"], data["experience_years_max"],
            data["education_level"],
            _json(data["required_skills"]) if data["required_skills"] is not None else None,
            data["requirements"], data["salary_min"], data["salary_max"],
            data["currency"], data["salary_period"], data["published_at"],
            data["published_at_raw"], data["published_at_precision"],
            data["deadline"], data["deadline_raw"], data["deadline_precision"],
            data["status"], data["source_status_raw"], data["collected_at"],
            data["collected_at"], data["collected_at"], content_hash,
            HASH_VERSION, run_id, _json(data["raw_payload"]),
        ),
    )
    return cursor.fetchone()


def _update_listing(cursor, opportunity, listing_id, run_id, content_hash,
                    identity_key, old_hash, old_version):
    data = opportunity.model_dump(mode="python")
    changed = content_hash != old_hash
    new_version = old_version + 1 if changed else old_version

    if changed:
        cursor.execute(
            """
            UPDATE bronze.source_listings
            SET source_url = %s,
                title = %s,
                organization = %s,
                description = %s,
                opportunity_type = %s,
                location = %s,
                work_modes = %s,
                employment_types = %s,
                categories = %s,
                experience_level = %s,
                experience_level_raw = %s,
                experience_years_min = %s,
                experience_years_max = %s,
                education_level = %s,
                required_skills = %s,
                requirements = %s,
                salary_min = %s,
                salary_max = %s,
                currency = %s,
                salary_period = %s,
                published_at = %s,
                published_at_raw = %s,
                published_at_precision = %s,
                deadline = %s,
                deadline_raw = %s,
                deadline_precision = %s,
                status = %s,
                source_status_raw = %s,
                collected_at = %s,
                last_seen_at = %s,
                content_hash = %s,
                hash_version = %s,
                content_version = %s,
                last_collection_run_id = %s,
                raw_payload = %s,
                updated_at = now()
            WHERE source_listing_id = %s
            """,
            (
                data["source_url"], data["title"], data["organization"],
                data["description"], data["opportunity_type"], data["location"],
                _json(data["work_modes"]) if data["work_modes"] is not None else None,
                _json(data["employment_types"]) if data["employment_types"] is not None else None,
                _json(data["categories"]) if data["categories"] is not None else None,
                data["experience_level"], data["experience_level_raw"],
                data["experience_years_min"], data["experience_years_max"],
                data["education_level"],
                _json(data["required_skills"]) if data["required_skills"] is not None else None,
                data["requirements"], data["salary_min"], data["salary_max"],
                data["currency"], data["salary_period"], data["published_at"],
                data["published_at_raw"], data["published_at_precision"],
                data["deadline"], data["deadline_raw"], data["deadline_precision"],
                data["status"], data["source_status_raw"], data["collected_at"],
                data["collected_at"], content_hash, HASH_VERSION, new_version,
                run_id, _json(data["raw_payload"]), listing_id,
            ),
        )
    else:
        # Keep the latest observation time and raw source payload without
        # incrementing the content version.
        cursor.execute(
            """
            UPDATE bronze.source_listings
            SET collected_at = %s,
                last_seen_at = %s,
                last_collection_run_id = %s,
                raw_payload = %s
            WHERE source_listing_id = %s
            """,
            (
                data["collected_at"], data["collected_at"], run_id,
                _json(data["raw_payload"]), listing_id,
            ),
        )

    return new_version, changed


def _insert_history(cursor, listing_id, run_id, content_hash, content_version,
                    opportunity):
    cursor.execute(
        """
        INSERT INTO bronze.source_listing_history (
            source_listing_id,
            content_version,
            content_hash,
            hash_version,
            contract_version,
            collection_run_id,
            standardized_payload,
            observed_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (source_listing_id, collection_run_id) DO NOTHING
        """,
        (
            listing_id,
            content_version,
            content_hash,
            HASH_VERSION,
            CONTRACT_VERSION,
            run_id,
            _json(_opportunity_payload(opportunity)),
            opportunity.collected_at,
        ),
    )


def persist_scrape_results(
    source_name: str,
    collection_mode: str,
    opportunities: Iterable[Opportunity],
    invalid_records: Iterable[InvalidRecord] = (),
    collection_scope: str = "default",
    run_id: str | None = None,
) -> dict:
    """
    Persist one scraper execution into the PostgreSQL Bronze layer.

    Returns counters for the completed collection run. A run containing
    rejected records is marked partial; a run with no rejected records
    is marked completed.
    """
    from uuid import uuid4

    run_id = run_id or str(uuid4())
    collection_mode = collection_mode.lower().strip()
    if collection_mode not in VALID_COLLECTION_MODES:
        raise ValueError(
            f"collection_mode must be one of {sorted(VALID_COLLECTION_MODES)}"
        )

    received = 0
    inserted = 0
    updated = 0
    unchanged = 0
    invalid = 0

    connection = _connect()
    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO bronze.collection_runs (
                        run_id, source_name, collection_scope,
                        collection_mode, status, contract_version,
                        hash_version, metadata
                    )
                    VALUES (%s, %s, %s, %s, 'running', %s, %s, %s)
                    """,
                    (
                        run_id, source_name, collection_scope,
                        collection_mode, CONTRACT_VERSION, HASH_VERSION,
                        _json({"pipeline": "scrapers"}),
                    ),
                )
                # Commit the run header separately so a later ingestion failure
                # can still mark this run as failed instead of losing the row.
                connection.commit()

                # Store scraper-reported invalid records first.
                for record in invalid_records:
                    _record_invalid(cursor, run_id, record)
                    invalid += 1

                for opportunity in opportunities:
                    received += 1
                    cursor.execute("SAVEPOINT opportunity_ingestion")
                    try:
                        _validate_opportunity(opportunity)
                        content_hash = generate_content_hash(opportunity)
                        identity_key = "id:" + opportunity.source_opportunity_id

                        cursor.execute(
                            """
                            SELECT source_listing_id, content_hash, content_version
                            FROM bronze.source_listings
                            WHERE source_name = %s AND source_identity_key = %s
                            FOR UPDATE
                            """,
                            (source_name, identity_key),
                        )
                        existing = cursor.fetchone()

                        if existing is None:
                            listing_id, version = _insert_listing(
                                cursor, opportunity, run_id,
                                content_hash, identity_key,
                            )
                            outcome = "inserted"
                            inserted += 1
                            _insert_history(
                                cursor, listing_id, run_id, content_hash,
                                version, opportunity,
                            )
                        else:
                            listing_id, old_hash, old_version = existing
                            version, changed = _update_listing(
                                cursor, opportunity, listing_id, run_id,
                                content_hash, identity_key, old_hash, old_version,
                            )
                            if changed:
                                outcome = "updated"
                                updated += 1
                                _insert_history(
                                    cursor, listing_id, run_id, content_hash,
                                    version, opportunity,
                                )
                            else:
                                outcome = "unchanged"
                                unchanged += 1

                        cursor.execute(
                            """
                            INSERT INTO bronze.ingestion_observations (
                                source_listing_id,
                                collection_run_id,
                                observation_hash,
                                observed_at,
                                outcome
                            )
                            VALUES (%s, %s, %s, %s, %s)
                            ON CONFLICT (source_listing_id, collection_run_id)
                            DO NOTHING
                            """,
                            (
                                listing_id, run_id, content_hash,
                                opportunity.collected_at, outcome,
                            ),
                        )
                        cursor.execute("RELEASE SAVEPOINT opportunity_ingestion")

                    except Exception as exc:
                        cursor.execute("ROLLBACK TO SAVEPOINT opportunity_ingestion")
                        cursor.execute("RELEASE SAVEPOINT opportunity_ingestion")
                        invalid += 1
                        raw_payload = opportunity.model_dump(
                            mode="json",
                            exclude_none=False,
                        )
                        failure_stage = (
                            "identity"
                            if "source_opportunity_id" in str(exc)
                            else "ingestion"
                        )
                        rejection_hash = _stable_hash({
                            "source_name": source_name,
                            "payload": raw_payload,
                            "error": str(exc),
                        })
                        cursor.execute(
                            """
                            INSERT INTO bronze.invalid_records (
                                collection_run_id,
                                source_opportunity_id,
                                source_url,
                                failure_stage,
                                error_code,
                                error_message,
                                error_details,
                                record_payload,
                                rejection_hash,
                                observed_at
                            )
                            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                            ON CONFLICT (collection_run_id, rejection_hash)
                            DO NOTHING
                            """,
                            (
                                run_id,
                                opportunity.source_opportunity_id,
                                opportunity.source_url,
                                failure_stage,
                                type(exc).__name__,
                                str(exc)[:4000] or "Ingestion failed",
                                _json({"exception_type": type(exc).__name__}),
                                _json(raw_payload),
                                rejection_hash,
                                opportunity.collected_at or datetime.now(timezone.utc),
                            ),
                        )

                final_status = "partial" if invalid else "completed"
                cursor.execute(
                    """
                    UPDATE bronze.collection_runs
                    SET status = %s,
                        finished_at = now(),
                        records_received = %s,
                        records_inserted = %s,
                        records_updated = %s,
                        records_unchanged = %s,
                        records_invalid = %s
                    WHERE run_id = %s
                    """,
                    (
                        final_status, received, inserted, updated,
                        unchanged, invalid, run_id,
                    ),
                )

        return {
            "run_id": run_id,
            "status": "partial" if invalid else "completed",
            "records_received": received,
            "records_inserted": inserted,
            "records_updated": updated,
            "records_unchanged": unchanged,
            "records_invalid": invalid,
        }

    except Exception as exc:
        connection.rollback()
        try:
            with connection:
                with connection.cursor() as cursor:
                    cursor.execute(
                        """
                        UPDATE bronze.collection_runs
                        SET status = 'failed',
                            finished_at = now(),
                            error_message = %s
                        WHERE run_id = %s AND status = 'running'
                        """,
                        (str(exc)[:4000], run_id),
                    )
        except Exception:
            pass
        raise
    finally:
        connection.close()
