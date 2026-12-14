-- Raw Olist tables. Column names mirror the Kaggle CSV headers exactly (typos included,
-- e.g. "lenght"), so the load is a straight COPY and the raw layer stays faithful to source.
-- Numeric product attributes are NUMERIC because the CSVs store them as floats ("40.0").

CREATE TABLE IF NOT EXISTS olist_source.customers (
    customer_id              TEXT PRIMARY KEY,
    customer_unique_id       TEXT NOT NULL,
    customer_zip_code_prefix TEXT,
    customer_city            TEXT,
    customer_state           TEXT
);

CREATE TABLE IF NOT EXISTS olist_source.sellers (
    seller_id              TEXT PRIMARY KEY,
    seller_zip_code_prefix TEXT,
    seller_city            TEXT,
    seller_state           TEXT
);

CREATE TABLE IF NOT EXISTS olist_source.products (
    product_id                 TEXT PRIMARY KEY,
    product_category_name      TEXT,
    product_name_lenght        NUMERIC,
    product_description_lenght NUMERIC,
    product_photos_qty         NUMERIC,
    product_weight_g           NUMERIC,
    product_length_cm          NUMERIC,
    product_height_cm          NUMERIC,
    product_width_cm           NUMERIC
);

CREATE TABLE IF NOT EXISTS olist_source.product_category_name_translation (
    product_category_name         TEXT PRIMARY KEY,
    product_category_name_english TEXT
);

-- Many rows per zip prefix and no natural key: kept as a plain reference table.
CREATE TABLE IF NOT EXISTS olist_source.geolocation (
    geolocation_zip_code_prefix TEXT,
    geolocation_lat             DOUBLE PRECISION,
    geolocation_lng             DOUBLE PRECISION,
    geolocation_city            TEXT,
    geolocation_state           TEXT
);
CREATE INDEX IF NOT EXISTS geolocation_zip_idx
    ON olist_source.geolocation (geolocation_zip_code_prefix);

-- Olist timestamps are local Brazilian time without an offset; the simulator interprets
-- them as America/Sao_Paulo when writing timestamptz values into the shop schema.
CREATE TABLE IF NOT EXISTS olist_source.orders (
    order_id                      TEXT PRIMARY KEY,
    customer_id                   TEXT NOT NULL,
    order_status                  TEXT NOT NULL,
    order_purchase_timestamp      TIMESTAMP NOT NULL,
    order_approved_at             TIMESTAMP,
    order_delivered_carrier_date  TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP
);
CREATE INDEX IF NOT EXISTS orders_purchase_ts_idx
    ON olist_source.orders (order_purchase_timestamp);

CREATE TABLE IF NOT EXISTS olist_source.order_items (
    order_id            TEXT NOT NULL,
    order_item_id       INTEGER NOT NULL,
    product_id          TEXT NOT NULL,
    seller_id           TEXT NOT NULL,
    shipping_limit_date TIMESTAMP,
    price               NUMERIC(12, 2),
    freight_value       NUMERIC(12, 2),
    PRIMARY KEY (order_id, order_item_id)
);

CREATE TABLE IF NOT EXISTS olist_source.order_payments (
    order_id             TEXT NOT NULL,
    payment_sequential   INTEGER NOT NULL,
    payment_type         TEXT,
    payment_installments INTEGER,
    payment_value        NUMERIC(12, 2),
    PRIMARY KEY (order_id, payment_sequential)
);

-- review_id is NOT unique in the dataset (one review can cover several orders).
CREATE TABLE IF NOT EXISTS olist_source.order_reviews (
    review_id               TEXT NOT NULL,
    order_id                TEXT NOT NULL,
    review_score            SMALLINT,
    review_comment_title    TEXT,
    review_comment_message  TEXT,
    review_creation_date    TIMESTAMP,
    review_answer_timestamp TIMESTAMP,
    PRIMARY KEY (review_id, order_id)
);
CREATE INDEX IF NOT EXISTS order_reviews_order_idx ON olist_source.order_reviews (order_id);
