"""Generate a small, synthetic dataset in the exact Olist CSV format.

Used by tests and CI (no Kaggle account needed) and for a quick local demo. It deliberately
reproduces the quirks of the real files: a BOM on the translation CSV, float-typed product
attributes, zip prefixes with leading zeros, empty strings for NULLs, review ids shared by
several orders, and out-of-order lifecycle timestamps.
"""

from __future__ import annotations

import csv
import random
import uuid
from datetime import datetime, timedelta
from pathlib import Path

from contextforge.ingest.olist_files import OLIST_TABLES

TS_FORMAT = "%Y-%m-%d %H:%M:%S"
STATES = {
    "SP": ["sao paulo", "campinas", "guarulhos"],
    "RJ": ["rio de janeiro", "niteroi"],
    "MG": ["belo horizonte", "uberlandia"],
    "RS": ["porto alegre"],
    "PR": ["curitiba"],
}
CATEGORIES = {
    "beleza_saude": "health_beauty",
    "cama_mesa_banho": "bed_bath_table",
    "esporte_lazer": "sports_leisure",
    "informatica_acessorios": "computers_accessories",
    "moveis_decoracao": "furniture_decor",
}
PAYMENT_TYPES = ["credit_card", "boleto", "voucher", "debit_card"]
COMMENTS = [
    ("", ""),
    ("otimo", "Produto chegou antes do prazo, recomendo."),
    ("", "Entrega atrasou e ninguem respondeu meu contato."),
    ("ruim", "Veio com defeito, quero devolver."),
    ("", "Tudo certo."),
]


def _id(rng: random.Random) -> str:
    return uuid.UUID(int=rng.getrandbits(128)).hex


def _ts(value: datetime | None) -> str:
    return value.strftime(TS_FORMAT) if value else ""


def _zip(rng: random.Random) -> str:
    return f"{rng.randint(1000, 99999):05d}"


def generate_sample(target_dir: Path, n_orders: int = 200, seed: int = 42) -> dict[str, Path]:
    rng = random.Random(seed)
    target_dir.mkdir(parents=True, exist_ok=True)
    rows: dict[str, list[list[object]]] = {spec.table: [] for spec in OLIST_TABLES}

    # Category "pcs" has products but no translation, like the real dataset.
    for pt, en in CATEGORIES.items():
        rows["product_category_name_translation"].append([pt, en])
    product_categories = [*CATEGORIES, "pcs", ""]

    sellers = []
    for _ in range(max(3, n_orders // 20)):
        state = rng.choice(list(STATES))
        seller_id = _id(rng)
        sellers.append(seller_id)
        rows["sellers"].append([seller_id, _zip(rng), rng.choice(STATES[state]), state])

    products = []
    for _ in range(max(5, n_orders // 4)):
        product_id = _id(rng)
        products.append(product_id)
        category = rng.choice(product_categories)
        dims = [f"{float(rng.randint(5, 80))}" for _ in range(3)]
        rows["products"].append(
            [
                product_id,
                category,
                "" if not category else f"{float(rng.randint(20, 60))}",
                "" if not category else f"{float(rng.randint(100, 3000))}",
                "" if not category else f"{float(rng.randint(1, 6))}",
                f"{float(rng.randint(100, 20000))}",
                *dims,
            ]
        )

    for state, cities in STATES.items():
        for city in cities:
            for _ in range(2):
                rows["geolocation"].append(
                    [
                        _zip(rng),
                        round(rng.uniform(-30, -15), 6),
                        round(rng.uniform(-55, -40), 6),
                        city,
                        state,
                    ]
                )

    unique_customers = [_id(rng) for _ in range(max(2, int(n_orders * 0.9)))]
    start = datetime(2017, 1, 5, 8, 0, 0)
    shared_review_id: str | None = None

    for i in range(n_orders):
        order_id, customer_id = _id(rng), _id(rng)
        state = rng.choice(list(STATES))
        rows["customers"].append(
            [customer_id, rng.choice(unique_customers), _zip(rng), rng.choice(STATES[state]), state]
        )

        purchased = start + timedelta(minutes=i * rng.randint(30, 240))
        approved_ts = purchased + timedelta(minutes=rng.randint(5, 600))
        carrier_ts = approved_ts + timedelta(days=rng.randint(1, 4))
        delivered_ts = carrier_ts + timedelta(days=rng.randint(2, 15))
        estimated = purchased + timedelta(days=rng.randint(10, 30))
        approved: datetime | None = approved_ts
        carrier: datetime | None = carrier_ts
        delivered: datetime | None = delivered_ts
        roll = rng.random()
        if roll < 0.05:
            status, carrier, delivered = "canceled", None, None
            if rng.random() < 0.5:
                approved = None
        elif roll < 0.07:
            status, carrier, delivered = "unavailable", None, None
        elif roll < 0.10:
            status, delivered = "shipped", None
        elif roll < 0.12:
            status, carrier, delivered = "invoiced", None, None
        else:
            status = "delivered"
            if rng.random() < 0.05:  # real data has carrier dates after customer delivery
                carrier = delivered_ts + timedelta(hours=3)
        estimated_midnight = estimated.replace(hour=0, minute=0, second=0)
        rows["orders"].append(
            [
                order_id,
                customer_id,
                status,
                _ts(purchased),
                _ts(approved),
                _ts(carrier),
                _ts(delivered),
                _ts(estimated_midnight),
            ]
        )

        for item_no in range(1, rng.choice([1, 1, 1, 2, 3]) + 1):
            rows["order_items"].append(
                [
                    order_id,
                    item_no,
                    rng.choice(products),
                    rng.choice(sellers),
                    _ts(purchased + timedelta(days=6)),
                    f"{rng.uniform(10, 500):.2f}",
                    f"{rng.uniform(5, 60):.2f}",
                ]
            )
        for seq in range(1, rng.choice([1, 1, 1, 2]) + 1):
            rows["order_payments"].append(
                [
                    order_id,
                    seq,
                    rng.choice(PAYMENT_TYPES),
                    rng.randint(1, 10),
                    f"{rng.uniform(10, 600):.2f}",
                ]
            )

        if status != "invoiced":
            review_basis = delivered or approved or purchased
            created = (review_basis + timedelta(days=1)).replace(hour=0, minute=0, second=0)
            answered = created + timedelta(days=rng.randint(0, 3), hours=rng.randint(1, 20))
            title, message = rng.choice(COMMENTS)
            if shared_review_id is None:
                shared_review_id = review_id = _id(rng)
            elif i % 50 == 0:
                review_id = shared_review_id  # same review id on a second order
            else:
                review_id = _id(rng)
            rows["order_reviews"].append(
                [
                    review_id,
                    order_id,
                    rng.randint(1, 5),
                    title,
                    message,
                    _ts(created),
                    _ts(answered),
                ]
            )

    written: dict[str, Path] = {}
    for spec in OLIST_TABLES:
        path = target_dir / spec.filename
        encoding = "utf-8-sig" if spec.table == "product_category_name_translation" else "utf-8"
        with path.open("w", encoding=encoding, newline="") as fh:
            writer = csv.writer(fh, quoting=csv.QUOTE_MINIMAL)
            writer.writerow(spec.columns)
            writer.writerows(rows[spec.table])
        written[spec.table] = path
    return written
