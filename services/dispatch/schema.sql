CREATE TABLE IF NOT EXISTS couriers (
    id     uuid PRIMARY KEY DEFAULT uuidv7(),
    fleet  text NOT NULL,
    status text NOT NULL DEFAULT 'available' CHECK (status IN ('available', 'busy'))
);

CREATE TABLE IF NOT EXISTS assignments (
    id                uuid PRIMARY KEY DEFAULT uuidv7(),
    order_id          uuid NOT NULL UNIQUE,
    courier_id        uuid NOT NULL REFERENCES couriers (id),
    status            text NOT NULL DEFAULT 'assigned'
                      CHECK (status IN ('assigned', 'picked_up', 'delivered', 'failed', 'cancelled')),
    pickup_zone_id    integer NOT NULL,
    dropoff_zone_id   integer NOT NULL,
    courier_pay_cents integer NOT NULL,
    picked_up_at      timestamp,
    delivered_at      timestamp,
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS one_active_job_per_courier
    ON assignments (courier_id) WHERE status IN ('assigned', 'picked_up');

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
