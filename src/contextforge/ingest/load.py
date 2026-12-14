"""Load the Olist CSVs into Postgres.

Step 1  COPY every CSV into olist_source.* (raw, faithful to the files).
Step 2  Seed the shop schema with reference data that exists before any order is placed:
        product categories, sellers and products. Customers, orders, items, payments and
        reviews are *not* copied: the simulator creates them over time, so CDC sees them
        arrive the way they would in a real app.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path

import psycopg
from psycopg import sql

from contextforge.ingest.olist_files import OLIST_TABLES, validate_olist_dir


@dataclass(frozen=True)
class LoadResult:
    table: str
    rows_in_file: int
    rows_loaded: int

    @property
    def rows_skipped(self) -> int:
        return self.rows_in_file - self.rows_loaded


SEED_SHOP_SQL = (
    """
    INSERT INTO shop.product_categories (category_name, category_name_en)
    SELECT product_category_name, product_category_name_english
    FROM olist_source.product_category_name_translation
    UNION
    SELECT DISTINCT p.product_category_name, NULL
    FROM olist_source.products p
    WHERE p.product_category_name IS NOT NULL
      AND NOT EXISTS (
          SELECT 1 FROM olist_source.product_category_name_translation t
          WHERE t.product_category_name = p.product_category_name)
    ON CONFLICT (category_name) DO UPDATE
        SET category_name_en = EXCLUDED.category_name_en
        WHERE shop.product_categories.category_name_en
              IS DISTINCT FROM EXCLUDED.category_name_en
    """,
    """
    INSERT INTO shop.sellers (seller_id, zip_code_prefix, city, state)
    SELECT seller_id, seller_zip_code_prefix, seller_city, seller_state
    FROM olist_source.sellers
    ON CONFLICT (seller_id) DO NOTHING
    """,
    """
    INSERT INTO shop.products (
        product_id, category_name, name_length, description_length, photos_qty,
        weight_g, length_cm, height_cm, width_cm)
    SELECT product_id, product_category_name,
           round(product_name_lenght)::int, round(product_description_lenght)::int,
           round(product_photos_qty)::int, round(product_weight_g)::int,
           round(product_length_cm)::int, round(product_height_cm)::int,
           round(product_width_cm)::int
    FROM olist_source.products
    ON CONFLICT (product_id) DO NOTHING
    """,
)


def _count_data_rows(path: Path) -> int:
    # Count records with the csv module: review comments contain embedded newlines.
    with path.open(encoding="utf-8-sig", newline="") as fh:
        return max(sum(1 for _ in csv.reader(fh)) - 1, 0)


def copy_csv(conn: psycopg.Connection, table: str, columns: tuple[str, ...], path: Path) -> int:
    """COPY a CSV into olist_source.<table> through a temp staging table, so duplicate keys
    in the file are skipped (and counted) instead of aborting the whole load."""
    target = sql.Identifier("olist_source", table)
    staging = sql.Identifier(f"stg_{table}")
    cols = sql.SQL(", ").join(sql.Identifier(c) for c in columns)
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL("CREATE TEMP TABLE {} (LIKE {}) ON COMMIT DROP").format(staging, target)
        )
        copy_stmt = sql.SQL(
            "COPY {} ({}) FROM STDIN WITH (FORMAT csv, HEADER true, FORCE_NULL ({}))"
        ).format(staging, cols, cols)
        with path.open("rb") as fh, cur.copy(copy_stmt) as copy:
            while chunk := fh.read(1 << 20):
                copy.write(chunk)
        cur.execute(
            sql.SQL("INSERT INTO {} ({}) SELECT {} FROM {} ON CONFLICT DO NOTHING").format(
                target, cols, cols, staging
            )
        )
        return cur.rowcount


def load_olist(conn: psycopg.Connection, data_dir: Path, truncate: bool = True) -> list[LoadResult]:
    files = validate_olist_dir(data_dir)
    results: list[LoadResult] = []
    with conn.transaction():
        if truncate:
            tables = sql.SQL(", ").join(
                sql.Identifier("olist_source", spec.table) for spec in OLIST_TABLES
            )
            conn.execute(sql.SQL("TRUNCATE {}").format(tables))
        for spec in OLIST_TABLES:
            path = files[spec.table]
            loaded = copy_csv(conn, spec.table, spec.columns, path)
            results.append(LoadResult(spec.table, _count_data_rows(path), loaded))
    return results


def seed_shop_reference_data(conn: psycopg.Connection) -> dict[str, int]:
    counts: dict[str, int] = {}
    with conn.transaction(), conn.cursor() as cur:
        tables = ("product_categories", "sellers", "products")
        for name, stmt in zip(tables, SEED_SHOP_SQL, strict=True):
            cur.execute(stmt)
            counts[name] = cur.rowcount
    return counts
