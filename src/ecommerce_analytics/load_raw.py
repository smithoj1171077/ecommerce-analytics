"""Load the Instacart CSVs into the `raw` schema of Postgres using COPY.

Raw tables mirror the source files exactly (same columns, faithful types, no cleaning),
plus a `_loaded_at` audit column. Each table is truncated and reloaded in its own
transaction, so the script is safe to re-run.

Usage:
    uv run load-raw                      # load every table
    uv run load-raw --tables orders products
    uv run load-raw --recreate           # drop and recreate tables (after changing DDL below)
"""

import argparse
import logging
import os
import time
from pathlib import Path

import psycopg
from dotenv import load_dotenv
from psycopg import sql

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = ROOT / "data" / "instacart-online-grocery-basket-analysis-dataset"
SCHEMA = "raw"
CHUNK_SIZE = 1024 * 1024  # 1 MiB

# table name -> (csv file, column definitions in CSV order)
TABLES: dict[str, tuple[str, list[tuple[str, str]]]] = {
    "aisles": (
        "aisles.csv",
        [("aisle_id", "integer"), ("aisle", "text")],
    ),
    "departments": (
        "departments.csv",
        [("department_id", "integer"), ("department", "text")],
    ),
    "products": (
        "products.csv",
        [
            ("product_id", "integer"),
            ("product_name", "text"),
            ("aisle_id", "integer"),
            ("department_id", "integer"),
        ],
    ),
    "orders": (
        "orders.csv",
        [
            ("order_id", "integer"),
            ("user_id", "integer"),
            ("eval_set", "text"),
            ("order_number", "smallint"),
            ("order_dow", "smallint"),
            ("order_hour_of_day", "smallint"),  # zero-padded in the CSV ("08"); casts cleanly
            ("days_since_prior_order", "numeric(4, 1)"),  # "15.0"; empty for a user's first order
        ],
    ),
    "order_products__prior": (
        "order_products__prior.csv",
        [
            ("order_id", "integer"),
            ("product_id", "integer"),
            ("add_to_cart_order", "smallint"),
            ("reordered", "smallint"),
        ],
    ),
    "order_products__train": (
        "order_products__train.csv",
        [
            ("order_id", "integer"),
            ("product_id", "integer"),
            ("add_to_cart_order", "smallint"),
            ("reordered", "smallint"),
        ],
    ),
}

log = logging.getLogger("load_raw")


def connect() -> psycopg.Connection:
    load_dotenv(ROOT / ".env")
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5433")),
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        dbname=os.environ["POSTGRES_DB"],
        autocommit=True,  # transactions are opened explicitly per table
    )


def create_table(cur: psycopg.Cursor, table: str, columns: list[tuple[str, str]], recreate: bool) -> None:
    ident = sql.Identifier(SCHEMA, table)
    if recreate:
        # CASCADE also drops dependent dbt views; `dbt build` recreates them.
        cur.execute(sql.SQL("DROP TABLE IF EXISTS {} CASCADE").format(ident))

    column_defs = sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(name), sql.SQL(dtype)) for name, dtype in columns
    )
    cur.execute(
        sql.SQL(
            "CREATE TABLE IF NOT EXISTS {} ({}, _loaded_at timestamptz NOT NULL DEFAULT now())"
        ).format(ident, column_defs)
    )
    cur.execute(sql.SQL("TRUNCATE {}").format(ident))


def copy_csv(cur: psycopg.Cursor, table: str, columns: list[tuple[str, str]], csv_path: Path) -> int:
    """Stream the CSV into the table and return the number of data lines in the file."""
    copy_stmt = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT csv, HEADER true)").format(
        sql.Identifier(SCHEMA, table),
        sql.SQL(", ").join(sql.Identifier(name) for name, _ in columns),
    )
    newlines = 0
    last_byte = b""
    with csv_path.open("rb") as f, cur.copy(copy_stmt) as copy:
        while chunk := f.read(CHUNK_SIZE):
            copy.write(chunk)
            newlines += chunk.count(b"\n")
            last_byte = chunk[-1:]

    total_lines = newlines + (1 if last_byte and last_byte != b"\n" else 0)
    return total_lines - 1  # minus header


def load_table(conn: psycopg.Connection, table: str, recreate: bool) -> None:
    csv_name, columns = TABLES[table]
    csv_path = DATA_DIR / csv_name
    if not csv_path.exists():
        raise FileNotFoundError(f"{csv_path} not found - run scripts/download.py first")

    size_mb = csv_path.stat().st_size / 1e6
    log.info("Loading %s.%s from %s (%.0f MB)", SCHEMA, table, csv_name, size_mb)
    start = time.perf_counter()

    with conn.transaction(), conn.cursor() as cur:
        create_table(cur, table, columns, recreate)
        expected = copy_csv(cur, table, columns, csv_path)
        loaded = cur.rowcount
        if loaded != expected:
            # Raising inside the transaction rolls the load back.
            raise RuntimeError(f"{table}: CSV has {expected:,} data lines but COPY loaded {loaded:,} rows")
        cur.execute(sql.SQL("ANALYZE {}").format(sql.Identifier(SCHEMA, table)))

    elapsed = time.perf_counter() - start
    log.info("  %s rows in %.1fs (%.0f MB/s)", f"{loaded:,}", elapsed, size_mb / elapsed)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--tables", nargs="+", choices=list(TABLES), default=list(TABLES))
    parser.add_argument("--recreate", action="store_true", help="drop and recreate tables before loading")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S"
    )

    start = time.perf_counter()
    with connect() as conn:
        conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(SCHEMA)))
        for table in args.tables:
            load_table(conn, table, args.recreate)
    log.info("Done: %d table(s) in %.1fs", len(args.tables), time.perf_counter() - start)


if __name__ == "__main__":
    main()
