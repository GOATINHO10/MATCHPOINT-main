#!/usr/bin/env python3
"""MATCHPOINT: load the 20 dbt Gold tables from PostgreSQL into ClickHouse.

Full refresh with atomic swap:
  1. Read the real column types of each Gold table from PostgreSQL
     (information_schema), so nothing is guessed.
  2. Create <table>__new in ClickHouse and load all rows into it.
  3. Validate row counts (PostgreSQL snapshot vs ClickHouse) for ALL tables.
  4. Only if every table passed, swap each __new table into place
     (EXCHANGE TABLES, or RENAME on the first run) and drop the old data.

If anything fails before step 4, the live ClickHouse tables are untouched.

Usage (from the project root):
    python clickhouse_loader/gold_loader.py --dry-run     # print DDL only
    python clickhouse_loader/gold_loader.py               # real load
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import uuid
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal, getcontext
from typing import Any, Callable

import clickhouse_connect
import psycopg2
import psycopg2.extras

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # python-dotenv is optional
    pass

getcontext().prec = 60
log = logging.getLogger("gold_loader")

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
GOLD_TABLES = [
    # dimensions
    "dim_sources", "dim_organizations", "dim_locations", "dim_skills",
    "dim_categories", "dim_dates",
    # facts and bridges
    "fct_collection_runs", "fct_opportunities", "fct_opportunity_sources",
    "bridge_opportunity_categories", "bridge_opportunity_employment_types",
    "bridge_opportunity_skills", "bridge_opportunity_work_modes",
    # marts
    "mart_opportunities_by_category", "mart_opportunities_by_employment_type",
    "mart_opportunities_by_location", "mart_opportunities_by_source",
    "mart_opportunities_by_work_mode", "mart_opportunity_lifecycle_trends",
    "mart_skill_demand",
]

# ClickHouse ORDER BY keys = the column dbt tests as unique (gold_schema.yml).
# Sort-key columns are created NOT NULL; the load fails loudly if a NULL shows up.
SORT_KEYS: dict[str, list[str]] = {
    # dimensions
    "dim_sources": ["source_name"],
    "dim_organizations": ["organization_key"],
    "dim_locations": ["location_key"],
    "dim_skills": ["skill_key"],
    "dim_categories": ["category_key"],
    "dim_dates": ["date_key"],
    # facts and bridges
    "fct_collection_runs": ["run_id"],
    "fct_opportunities": ["opportunity_id"],
    "fct_opportunity_sources": ["source_listing_id"],
    "bridge_opportunity_categories": ["opportunity_category_id"],
    "bridge_opportunity_employment_types": ["opportunity_employment_type_id"],
    "bridge_opportunity_skills": ["opportunity_skill_id"],
    "bridge_opportunity_work_modes": ["opportunity_work_mode_id"],
    # marts
    "mart_opportunities_by_category": ["category_key"],
    "mart_opportunities_by_employment_type": ["employment_type_bucket_key"],
    "mart_opportunities_by_location": ["location_key"],
    "mart_opportunities_by_source": ["source_name"],
    "mart_opportunities_by_work_mode": ["work_mode_bucket_key"],
    "mart_opportunity_lifecycle_trends": ["trend_bucket_key"],
    "mart_skill_demand": ["skill_key"],
}

# JSONB columns that hold flat arrays of tags -> Array(String) in ClickHouse.
JSON_ARRAY_COLUMNS = {"work_modes", "employment_types", "categories", "required_skills"}

# ClickHouse Date32 / DateTime64 only cover 1900-01-01 .. 2299-12-31.
MIN_DATE, MAX_DATE = date(1900, 1, 1), date(2299, 12, 31)
MIN_DT = datetime(1900, 1, 1, tzinfo=timezone.utc)
MAX_DT = datetime(2299, 12, 31, 23, 59, 59, tzinfo=timezone.utc)

CLAMPED: Counter = Counter()  # (table, column) -> number of clamped values


# --------------------------------------------------------------------------
# Type mapping PostgreSQL -> ClickHouse
# --------------------------------------------------------------------------
def _to_uuid(v: Any) -> uuid.UUID:
    return v if isinstance(v, uuid.UUID) else uuid.UUID(str(v))


def _json_text(v: Any) -> str:
    return json.dumps(v, ensure_ascii=False, default=str)


def _json_tags(v: Any) -> list[str]:
    if v is None:
        return []
    if not isinstance(v, list):
        v = [v]
    return [x if isinstance(x, str) else _json_text(x) for x in v if x is not None]


ARRAY_ELEMENTS: dict[str, tuple[str, Callable[[Any], Any]]] = {
    "text": ("String", str), "varchar": ("String", str), "bpchar": ("String", str),
    "int2": ("Int16", int), "int4": ("Int32", int), "int8": ("Int64", int),
    "bool": ("Bool", bool), "float4": ("Float32", float), "float8": ("Float64", float),
    "numeric": ("Float64", float), "uuid": ("UUID", _to_uuid),
}
STRING_TYPES = {"text", "character varying", "character", "name"}
SIMPLE_TYPES: dict[str, tuple[str, Callable[[Any], Any]]] = {
    "smallint": ("Int16", int), "integer": ("Int32", int), "bigint": ("Int64", int),
    "boolean": ("Bool", bool), "real": ("Float32", float),
    "double precision": ("Float64", float),
}


@dataclass
class Col:
    name: str
    ch_type: str
    convert: Callable[[Any], Any]


def make_col(table: str, row: tuple, is_key: bool) -> Col:
    name, data_type, udt, precision, scale = row
    dt = data_type.lower()
    is_array = False

    if dt == "array":
        base_elem, elem = ARRAY_ELEMENTS.get(udt.lstrip("_"), ("String", str))
        base = f"Array({base_elem})"
        conv = lambda v, e=elem: [e(x) for x in v if x is not None]  # noqa: E731
        is_array = True
    elif dt == "uuid":
        base, conv = "UUID", _to_uuid
    elif dt in STRING_TYPES or udt == "citext":
        base, conv = "String", str
    elif dt in SIMPLE_TYPES:
        base, conv = SIMPLE_TYPES[dt]
    elif dt == "numeric":
        if precision is None:  # unconstrained numeric, e.g. ROUND(x::NUMERIC, 2)
            p, s = 38, 6
        else:
            p = min(int(precision), 38)
            s = min(int(scale or 0), p)
        q = Decimal(1).scaleb(-s)
        base, conv = f"Decimal({p}, {s})", (lambda v, q=q: Decimal(v).quantize(q))
    elif dt == "date":
        def conv(v: Any, t=table, c=name) -> date:
            if isinstance(v, datetime):
                v = v.date()
            if v < MIN_DATE or v > MAX_DATE:
                CLAMPED[(t, c)] += 1
                return MIN_DATE if v < MIN_DATE else MAX_DATE
            return v
        base = "Date32"
    elif dt.startswith("timestamp"):
        def conv(v: datetime, t=table, c=name) -> datetime:
            v = v.replace(tzinfo=timezone.utc) if v.tzinfo is None else v.astimezone(timezone.utc)
            if v < MIN_DT or v > MAX_DT:
                CLAMPED[(t, c)] += 1
                return MIN_DT if v < MIN_DT else MAX_DT
            return v
        base = "DateTime64(3, 'UTC')"
    elif dt in ("json", "jsonb"):
        if name in JSON_ARRAY_COLUMNS:
            base, conv, is_array = "Array(String)", _json_tags, True
        else:
            base, conv = "String", _json_text
    else:
        log.warning("%s.%s: unmapped PostgreSQL type %r -> String", table, name, data_type)
        base, conv = "String", str

    if is_array:  # ClickHouse arrays cannot be Nullable: NULL becomes []
        return Col(name, base, lambda v, c=conv: [] if v is None else c(v))
    if is_key:
        def required(v: Any, t=table, c=name, f=conv) -> Any:
            if v is None:
                raise ValueError(f"NULL in sort-key column {t}.{c}")
            return f(v)
        return Col(name, base, required)
    return Col(name, f"Nullable({base})", lambda v, c=conv: None if v is None else c(v))


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------
def qch(name: str) -> str:
    return "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`"


def qpg(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def env(*names: str, default: str | None = None) -> str | None:
    for n in names:
        if os.getenv(n):
            return os.getenv(n)
    return default


def discover_schema(cur, explicit: str | None) -> str:
    if explicit:
        return explicit
    cur.execute(
        "SELECT table_schema FROM information_schema.tables "
        "WHERE table_name = 'fct_opportunities' ORDER BY table_schema"
    )
    found = [r[0] for r in cur.fetchall()]
    if not found:
        raise SystemExit(
            "Gold tables not found in PostgreSQL. Run `dbt build` first, or set "
            "PG_GOLD_SCHEMA if they live in a custom schema."
        )
    if len(found) > 1:
        log.warning("fct_opportunities found in several schemas %s; using %r. "
                    "Set PG_GOLD_SCHEMA to choose.", found, found[0])
    return found[0]


def fetch_columns(cur, schema: str, table: str) -> list[tuple]:
    cur.execute(
        "SELECT column_name, data_type, udt_name, numeric_precision, numeric_scale "
        "FROM information_schema.columns WHERE table_schema = %s AND table_name = %s "
        "ORDER BY ordinal_position",
        (schema, table),
    )
    return cur.fetchall()


def build_ddl(db: str, table: str, cols: list[Col], keys: list[str]) -> str:
    body = ",\n  ".join(f"{qch(c.name)} {c.ch_type}" for c in cols)
    order = "(" + ", ".join(qch(k) for k in keys) + ")" if keys else "tuple()"
    return f"CREATE TABLE {qch(db)}.{qch(table)} (\n  {body}\n) ENGINE = MergeTree\nORDER BY {order}"


def load_table(pg, ch, db: str, schema: str, table: str, cols: list[Col],
               target: str, batch_size: int) -> int:
    names = [c.name for c in cols]
    select = f"SELECT {', '.join(qpg(n) for n in names)} FROM {qpg(schema)}.{qpg(table)}"
    total = 0
    with pg.cursor(name=f"cur_{table}") as cur:
        cur.itersize = batch_size
        cur.execute(select)
        while True:
            rows = cur.fetchmany(batch_size)
            if not rows:
                break
            data = [[c.convert(v) for c, v in zip(cols, row)] for row in rows]
            ch.insert(target, data, column_names=names, database=db)
            total += len(data)
    return total


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------
def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true", help="print the ClickHouse DDL and exit")
    ap.add_argument("--tables", help="comma-separated subset of Gold tables")
    ap.add_argument("--batch-size", type=int, default=50_000)
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    tables = [t.strip() for t in args.tables.split(",")] if args.tables else GOLD_TABLES
    unknown = [t for t in tables if t not in GOLD_TABLES]
    if unknown:
        raise SystemExit(f"Unknown tables: {unknown}")

    pg = psycopg2.connect(
        host=env("PG_HOST", default="localhost"),
        port=int(env("PG_PORT", "POSTGRES_PORT", default="5432")),
        dbname=env("PG_DB", "POSTGRES_DB", default="matchpoint"),
        user=env("PG_USER", "POSTGRES_USER", default="matchpoint"),
        password=env("PG_PASSWORD", "POSTGRES_PASSWORD"),
    )
    # One read-only snapshot for ALL tables, so counts and data are consistent.
    pg.set_session(isolation_level="REPEATABLE READ", readonly=True, autocommit=False)
    psycopg2.extras.register_uuid()

    with pg.cursor() as cur:
        schema = discover_schema(cur, env("PG_GOLD_SCHEMA"))
        log.info("PostgreSQL Gold schema: %s", schema)
        plans: dict[str, tuple[list[Col], list[str]]] = {}
        missing = []
        for t in tables:
            raw = fetch_columns(cur, schema, t)
            if not raw:
                missing.append(t)
                continue
            names = {r[0] for r in raw}
            keys = [k for k in SORT_KEYS.get(t, []) if k in names]
            if SORT_KEYS.get(t) and len(keys) != len(SORT_KEYS[t]):
                log.warning("%s: sort key %s not found, using tuple()", t, SORT_KEYS[t])
                keys = []
            plans[t] = ([make_col(t, r, r[0] in keys) for r in raw], keys)
        if missing:
            raise SystemExit(f"Missing in PostgreSQL schema {schema!r}: {missing}. Run dbt first.")

    ch_db = env("CH_DATABASE", "CLICKHOUSE_DB", default="matchpoint_analytics")
    if args.dry_run:
        for t, (cols, keys) in plans.items():
            print(build_ddl(ch_db, t, cols, keys) + ";\n")
        log.info("Dry run complete: %d tables", len(plans))
        return 0

    ch = clickhouse_connect.get_client(
        host=env("CH_HOST", default="localhost"),
        port=int(env("CH_PORT", "CLICKHOUSE_PORT", default="8123")),
        username=env("CH_USER", "CLICKHOUSE_USER", default="default"),
        password=env("CH_PASSWORD", "CLICKHOUSE_PASSWORD", default=""),
    )
    db_exists = ch.query("SELECT count() FROM system.databases WHERE name = {n:String}",
                         parameters={"n": ch_db}).first_row[0]
    if not db_exists:
        ch.command(f"CREATE DATABASE {qch(ch_db)}")

    new_names = {t: f"{t}__new" for t in plans}
    counts: dict[str, int] = {}
    try:
        # Phase 1: load everything into __new tables and validate.
        for t, (cols, keys) in plans.items():
            ch.command(f"DROP TABLE IF EXISTS {qch(ch_db)}.{qch(new_names[t])}")
            ch.command(build_ddl(ch_db, new_names[t], cols, keys))
            with pg.cursor() as cur:
                cur.execute(f"SELECT count(*) FROM {qpg(schema)}.{qpg(t)}")
                expected = cur.fetchone()[0]
            loaded = load_table(pg, ch, ch_db, schema, t, cols, new_names[t], args.batch_size)
            actual = ch.query(f"SELECT count() FROM {qch(ch_db)}.{qch(new_names[t])}").first_row[0]
            if not (expected == loaded == actual):
                raise RuntimeError(f"{t}: row count mismatch pg={expected} loaded={loaded} ch={actual}")
            counts[t] = actual
            log.info("%-45s %10d rows OK", t, actual)

        # Phase 2: swap (only reached if every table validated).
        for t in plans:
            live = f"{qch(ch_db)}.{qch(t)}"
            new = f"{qch(ch_db)}.{qch(new_names[t])}"
            exists = ch.query(f"EXISTS TABLE {live}").first_row[0]
            if exists:
                ch.command(f"EXCHANGE TABLES {live} AND {new}")
                ch.command(f"DROP TABLE {new}")
            else:
                ch.command(f"RENAME TABLE {new} TO {live}")
        log.info("Swap complete for %d tables.", len(plans))
    except Exception:
        log.exception("Load failed. Live ClickHouse tables were NOT changed; dropping __new tables.")
        for t in plans:
            ch.command(f"DROP TABLE IF EXISTS {qch(ch_db)}.{qch(new_names[t])}")
        return 1
    finally:
        pg.rollback()
        pg.close()

    for (t, c), n in sorted(CLAMPED.items()):
        log.warning("%s.%s: %d out-of-range value(s) clamped to the ClickHouse date range", t, c, n)
    print("\nTable".ljust(46), "rows")
    for t, n in counts.items():
        print(t.ljust(45), n)
    return 0


if __name__ == "__main__":
    sys.exit(main())