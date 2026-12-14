CREATE TABLE IF NOT EXISTS newme27_orders (
    order_id TEXT PRIMARY KEY,
    telegram_id BIGINT NOT NULL,
    tariff TEXT NOT NULL CHECK (tariff IN ('sub_6','sub_12')),
    kind TEXT NOT NULL CHECK (kind IN ('new','returning','extension')),
    state TEXT NOT NULL CHECK (state IN ('creating','open','capturing','paid','applied','expired','cancelled','review','refund_review')),
    quote JSONB NOT NULL,
    original_minor BIGINT NOT NULL CHECK (original_minor > 0),
    discount_minor BIGINT NOT NULL,
    total_minor BIGINT NOT NULL CHECK (total_minor > 0 AND total_minor + discount_minor = original_minor),
    currency TEXT NOT NULL DEFAULT 'eur' CHECK (currency = 'eur'),
    previous_expiry TIMESTAMP,
    new_expiry TIMESTAMP,
    customer_id TEXT,
    subscription_id TEXT,
    session_id TEXT UNIQUE,
    payment_id TEXT UNIQUE,
    paid_at TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC'),
    next_check TIMESTAMP NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC'),
    review_reason TEXT
);

-- A reservation is released only on proven non-payment; refunds do not reset eligibility.
CREATE UNIQUE INDEX IF NOT EXISTS newme27_one_order_per_user
ON newme27_orders(telegram_id) WHERE state NOT IN ('expired','cancelled');
CREATE INDEX IF NOT EXISTS newme27_due ON newme27_orders(next_check)
WHERE state IN ('creating','open','capturing','paid');
