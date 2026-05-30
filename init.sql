CREATE TABLE IF NOT EXISTS order_metrics (
    id SERIAL PRIMARY KEY,
    timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    total_orders INTEGER,
    total_amount DOUBLE PRECISION,
    avg_amount DOUBLE PRECISION
);

CREATE INDEX IF NOT EXISTS idx_order_metrics_timestamp ON order_metrics (timestamp);

CREATE TABLE IF NOT EXISTS category_metrics (
    id SERIAL PRIMARY KEY,
    timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    category VARCHAR(50),
    order_count INTEGER,
    revenue DOUBLE PRECISION
);

CREATE INDEX IF NOT EXISTS idx_category_metrics_ts_cat ON category_metrics (timestamp, category);

CREATE TABLE IF NOT EXISTS region_metrics (
    id SERIAL PRIMARY KEY,
    timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    region VARCHAR(50),
    order_count INTEGER,
    revenue DOUBLE PRECISION
);

CREATE INDEX IF NOT EXISTS idx_region_metrics_ts_reg ON region_metrics (timestamp, region);
