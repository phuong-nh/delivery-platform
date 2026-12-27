DO $$ BEGIN CREATE TYPE order_state AS ENUM (
    'requested',
    'rejected',
    'paid',
    'assigned',
    'picked_up',
    'delivered',
    'failed_delivery',
    'refunding',
    'refunded'
);

EXCEPTION
WHEN duplicate_object THEN NULL;

END $$;

CREATE TABLE IF NOT EXISTS orders (
    id uuid PRIMARY KEY DEFAULT uuidv7(),
    idempotency_key text NOT NULL UNIQUE,
    source_trip_id text NOT NULL,
    state order_state NOT NULL DEFAULT 'requested',
    state_reason text,
    payment_id uuid,
    fleet text NOT NULL,
    pickup_zone_id integer NOT NULL,
    dropoff_zone_id integer NOT NULL,
    order_value_cents integer NOT NULL,
    tip_cents integer NOT NULL,
    courier_pay_cents integer NOT NULL,
    placed_at timestamp NOT NULL,
    -- NY local
    requested_at timestamp NOT NULL,
    -- NY local
    time_adjusted boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS outbox (
    id uuid PRIMARY KEY DEFAULT uuidv7(),
    aggregatetype text NOT NULL,
    -- topic
    aggregateid uuid NOT NULL,
    -- message key
    type text NOT NULL,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id uuid PRIMARY KEY,
    processed_at timestamptz NOT NULL DEFAULT now()
);

-- For timeouts.py
CREATE INDEX IF NOT EXISTS orders_waiting ON orders (state, updated_at)
WHERE
    state IN ('requested', 'paid', 'assigned', 'refunding');
