-- The operational database of the marketplace. Clean names, real types, FKs and checks,
-- plus created_at/updated_at audit columns: what a real app team would own.

CREATE OR REPLACE FUNCTION shop.set_updated_at() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$;

CREATE TABLE IF NOT EXISTS shop.product_categories (
    category_name    TEXT PRIMARY KEY,
    category_name_en TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS shop.sellers (
    seller_id       TEXT PRIMARY KEY,
    zip_code_prefix TEXT,
    city            TEXT,
    state           TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS shop.products (
    product_id         TEXT PRIMARY KEY,
    category_name      TEXT REFERENCES shop.product_categories (category_name),
    name_length        INTEGER,
    description_length INTEGER,
    photos_qty         INTEGER,
    weight_g           INTEGER,
    length_cm          INTEGER,
    height_cm          INTEGER,
    width_cm           INTEGER,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS shop.customers (
    customer_id        TEXT PRIMARY KEY,
    customer_unique_id TEXT NOT NULL,
    zip_code_prefix    TEXT,
    city               TEXT,
    state              TEXT,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS shop.orders (
    order_id              TEXT PRIMARY KEY,
    customer_id           TEXT NOT NULL REFERENCES shop.customers (customer_id),
    status                TEXT NOT NULL CHECK (status IN (
        'created', 'approved', 'invoiced', 'processing', 'shipped',
        'delivered', 'canceled', 'unavailable'
    )),
    purchased_at          TIMESTAMPTZ NOT NULL,
    approved_at           TIMESTAMPTZ,
    delivered_carrier_at  TIMESTAMPTZ,
    delivered_customer_at TIMESTAMPTZ,
    estimated_delivery_at TIMESTAMPTZ,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_customer_idx ON shop.orders (customer_id);

CREATE TABLE IF NOT EXISTS shop.order_items (
    order_id          TEXT NOT NULL REFERENCES shop.orders (order_id),
    order_item_id     INTEGER NOT NULL,
    product_id        TEXT NOT NULL REFERENCES shop.products (product_id),
    seller_id         TEXT NOT NULL REFERENCES shop.sellers (seller_id),
    shipping_limit_at TIMESTAMPTZ,
    price             NUMERIC(12, 2) NOT NULL CHECK (price >= 0),
    freight_value     NUMERIC(12, 2) NOT NULL CHECK (freight_value >= 0),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, order_item_id)
);

CREATE TABLE IF NOT EXISTS shop.order_payments (
    order_id           TEXT NOT NULL REFERENCES shop.orders (order_id),
    payment_sequential INTEGER NOT NULL,
    payment_type       TEXT NOT NULL,
    installments       INTEGER NOT NULL DEFAULT 1,
    amount             NUMERIC(12, 2) NOT NULL CHECK (amount >= 0),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (order_id, payment_sequential)
);

CREATE TABLE IF NOT EXISTS shop.order_reviews (
    review_id         TEXT NOT NULL,
    order_id          TEXT NOT NULL REFERENCES shop.orders (order_id),
    score             SMALLINT CHECK (score BETWEEN 1 AND 5),
    comment_title     TEXT,
    comment_message   TEXT,
    review_created_at TIMESTAMPTZ,
    answered_at       TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (review_id, order_id)
);

-- updated_at triggers + REPLICA IDENTITY FULL (so Debezium sees full before-images on
-- UPDATE/DELETE in Phase 2).
DO $$
DECLARE
    t TEXT;
BEGIN
    FOREACH t IN ARRAY ARRAY[
        'product_categories', 'sellers', 'products', 'customers',
        'orders', 'order_items', 'order_payments', 'order_reviews'
    ] LOOP
        EXECUTE format(
            'CREATE OR REPLACE TRIGGER set_updated_at BEFORE UPDATE ON shop.%I '
            'FOR EACH ROW EXECUTE FUNCTION shop.set_updated_at()', t);
        EXECUTE format('ALTER TABLE shop.%I REPLICA IDENTITY FULL', t);
    END LOOP;
END;
$$;

-- Logical-replication publication for Phase 2 (Debezium, pgoutput plugin).
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'contextforge_cdc') THEN
        CREATE PUBLICATION contextforge_cdc FOR TABLES IN SCHEMA shop;
    END IF;
END;
$$;
