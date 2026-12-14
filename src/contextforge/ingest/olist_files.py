"""The Olist Brazilian E-Commerce dataset: which CSVs exist and what they must contain.

Dataset: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce (CC BY-NC-SA 4.0).
The data is never committed to this repository; see `contextforge download-olist`.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class OlistTable:
    table: str
    filename: str
    columns: tuple[str, ...]


OLIST_TABLES: tuple[OlistTable, ...] = (
    OlistTable(
        "customers",
        "olist_customers_dataset.csv",
        (
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        ),
    ),
    OlistTable(
        "sellers",
        "olist_sellers_dataset.csv",
        ("seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"),
    ),
    OlistTable(
        "products",
        "olist_products_dataset.csv",
        (
            "product_id",
            "product_category_name",
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        ),
    ),
    OlistTable(
        "product_category_name_translation",
        "product_category_name_translation.csv",
        ("product_category_name", "product_category_name_english"),
    ),
    OlistTable(
        "geolocation",
        "olist_geolocation_dataset.csv",
        (
            "geolocation_zip_code_prefix",
            "geolocation_lat",
            "geolocation_lng",
            "geolocation_city",
            "geolocation_state",
        ),
    ),
    OlistTable(
        "orders",
        "olist_orders_dataset.csv",
        (
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ),
    ),
    OlistTable(
        "order_items",
        "olist_order_items_dataset.csv",
        (
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "price",
            "freight_value",
        ),
    ),
    OlistTable(
        "order_payments",
        "olist_order_payments_dataset.csv",
        (
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
        ),
    ),
    OlistTable(
        "order_reviews",
        "olist_order_reviews_dataset.csv",
        (
            "review_id",
            "order_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp",
        ),
    ),
)


class OlistFilesError(Exception):
    """The Olist CSVs are missing or don't look like the Kaggle release."""


def read_header(path: Path) -> list[str]:
    # utf-8-sig strips the BOM that some Olist files (e.g. the translation CSV) start with.
    with path.open(encoding="utf-8-sig", newline="") as fh:
        header = next(csv.reader(fh), [])
    return [h.strip() for h in header]


def validate_olist_dir(data_dir: Path) -> dict[str, Path]:
    """Check every expected CSV exists with the expected columns. Returns table -> path."""
    if not data_dir.is_dir():
        raise OlistFilesError(
            f"{data_dir} does not exist. Run `contextforge download-olist` or "
            "`contextforge generate-sample` first."
        )
    problems: list[str] = []
    found: dict[str, Path] = {}
    for spec in OLIST_TABLES:
        path = data_dir / spec.filename
        if not path.is_file():
            problems.append(f"missing {spec.filename}")
            continue
        header = read_header(path)
        if tuple(header) != spec.columns:
            problems.append(f"{spec.filename}: expected columns {list(spec.columns)}, got {header}")
            continue
        found[spec.table] = path
    if problems:
        raise OlistFilesError(f"Olist data in {data_dir} is incomplete: " + "; ".join(problems))
    return found
