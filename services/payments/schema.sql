CREATE TABLE IF NOT EXISTS payments (
    id             uuid PRIMARY KEY DEFAULT uuidv7(),
    order_id       uuid NOT NULL UNIQUE,
    amount_cents   integer NOT NULL,
    status         text NOT NULL CHECK (status IN ('authorized', 'failed', 'refunded', 'refund_failed')),
    failure_reason text,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS outbox (
    id            uuid PRIMARY KEY DEFAULT uuidv7(),
    aggregatetype text NOT NULL,
    aggregateid   uuid NOT NULL,
    type          text NOT NULL,
    payload       jsonb NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id     uuid PRIMARY KEY,
    processed_at timestamptz NOT NULL DEFAULT now()
);
