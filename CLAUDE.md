# CLAUDE.md

Backend for a food delivery platform, using NYC Uber/Lyft trips (TLC "High Volume For-Hire Vehicle" files) as stand-in orders. The aim is to practise an orchestrated saga over Kafka and see what happens under load and when services fail mid-order. Payments and couriers are mocked.

## Current state

Most of `docs/` describes the target design. What exists in code:

| Part | State |
|---|---|
| Orders (`services/orders`, Python/FastAPI) | `POST /v1/orders` only: stores the order and an `OrderPlaced` outbox row |
| Orders outbox to Kafka | Works through Debezium, topic `orders.events.v1` |
| Payments, Dispatch (Python), Notifications (Go) | `schema.sql` only |
| api-gateway (Go), replayer, Redis/Valkey, saga logic, Kafka consumers, Protobuf, Terraform/Kubernetes | Not started |

There are no tests, linter or CI yet.

## Layout

- `compose.yaml`: Postgres 18, Redpanda (Kafka API) and Kafka Connect with Debezium. Services run on the host, not in Compose.
- `deploy/postgres/init.sql`: one database and one login role per service.
- `deploy/debezium/orders-outbox.json`: connector config for the Orders outbox.
- `services/<name>/schema.sql`: tables for that service's database.
- `docs/`: design docs. `services.md` (service map), `saga.md` (sequence), `states.md` (order states), `events.md` (message contracts), `replayer.md` (trip-to-order mapping), `adr.md` (decisions).
- `raw_data/2026/fhvhv_tripdata_2026-MM.parquet`: Jan to Oct 2026, about 4.8 GB, gitignored. The data dictionary PDF is in `raw_data/`.

## Running it

This machine uses `podman` and `podman-compose`; there is no `docker`, `psql` or `rpk` on the host, so use the ones in the containers. Run everything from the repo root.

`.env` is gitignored and must set `POSTGRESQL_PORT`. Use 5433 to match the default `DATABASE_URL` in `services/orders/main.py`.

```bash
# Infrastructure
podman-compose up -d

# Orders schema: not applied automatically, and must exist before the connector is registered
podman exec -i postgres psql -U orders -d orders < services/orders/schema.sql

# Register or update the Debezium connector
curl -X PUT localhost:8083/connectors/orders-outbox/config \
  -H 'Content-Type: application/json' -d @deploy/debezium/orders-outbox.json
curl localhost:8083/connectors/orders-outbox/status

# Orders service
python3 -m venv services/orders/.venv
services/orders/.venv/bin/pip install -r services/orders/requirements.txt
services/orders/.venv/bin/uvicorn main:app --app-dir services/orders --reload --port 8000
```

Try it end to end:

```bash
curl -i localhost:8000/v1/orders -H 'Content-Type: application/json' -H 'Idempotency-Key: k1' \
  -d '{"source_trip_id":"t1","fleet":"B","pickup_zone_id":1,"dropoff_zone_id":2,"order_value_cents":1000,"tip_cents":0,"courier_pay_cents":700,"placed_at":"2026-01-21T08:00:00","requested_at":"2026-01-21T08:00:00"}'
podman exec postgres psql -U orders -d orders -c 'select aggregateid, type, payload from outbox'
podman exec redpanda rpk topic consume orders.events.v1
```

| Service | From the host | Between containers |
|---|---|---|
| Postgres | `localhost:5433` | `postgres:5432` |
| Kafka API | `localhost:19092` | `redpanda:9092` |
| Kafka Connect | `localhost:8083` | `connect:8083` |

- `init.sql` only runs on an empty volume. Changing it means recreating the volume or running the SQL by hand.
- `podman-compose down -v` deletes the databases, the topics and the connector registration, so redo the schema and connector steps afterwards.
- Schemas use `CREATE ... IF NOT EXISTS`: re-running one is safe but does not alter existing tables. There is no migration tool.

## How it fits together

Orders is the saga orchestrator. It sends commands to Payments and Dispatch on `*.commands.v1` topics, and they reply on `*.events.v1`. Services own their database and do not read each other's; IDs from another service are plain columns without foreign keys.

**Outbox.** A service writes its state change and its outgoing message in the same Postgres transaction, and never publishes to Kafka directly. Debezium's EventRouter then maps the outbox row:

| Outbox column | Becomes |
|---|---|
| `aggregatetype` | Topic, with `.v1` appended by the connector. Store `orders.events`, not `orders.events.v1` |
| `aggregateid` | Message key, always the order ID |
| `type` | `eventType` header |
| `id` | `id` header, used as the event ID |
| `payload` | Message value, as JSON |

**Duplicates.** Delivery is at least once. Consumers should insert the event ID into `processed_events` in the same transaction as their work and skip IDs already there. Notifications has no such table and relies on `UNIQUE (subscription_id, event_id)` in `deliveries`.

**Idempotent order creation.** `Idempotency-Key` is a required header, backed by a unique column. A repeated key returns the original order ID with 202 and writes no second event. The new body is not compared with the original.

## Conventions

- Money is integer cents, in `_cents` fields.
- Trip times (`placed_at`, `requested_at`, `picked_up_at`, `delivered_at`) are original trip times in New York local time: `timestamp` in SQL, `NaiveDatetime` in Pydantic. The API rejects values with an offset. System times (`created_at`, `updated_at`, `processed_at`) are `timestamptz`.
- IDs are UUIDv7 generated by Postgres (`uuidv7()`, needs Postgres 18).
- States are snake_case in SQL (`picked_up`) and PascalCase in the docs (`PickedUp`). Event types are PascalCase in both.
- About 1.3% of Jan and Feb trips have a pickup before the request. For those, `placed_at` is adjusted and `time_adjusted` is true; see `docs/replayer.md`.
- SQL is written by hand with psycopg 3 and a sync connection pool. There is no ORM.
- `requirements.txt` is a full `pip freeze` from the service's own venv.

## Where the code differs from the docs

- **Message envelope:** `events.md` puts `schema_version`, `occurred_at` and `producer` on every message. `OrderPlaced` has none of them yet, and its event ID and type are only in the Kafka headers.
- **`OrderPlaced` fields:** the payload includes `courier_pay_cents`, which `events.md` does not list.
- **Order creation:** the design has the gateway calling Orders over gRPC, with idempotency keys in Redis. Today Orders takes REST directly and keeps the keys in Postgres.
- **Other outboxes:** Payments and Dispatch have outbox tables but no connector, and their roles in `init.sql` lack the `REPLICATION` that `orders` has.
- **`README.md`** still says "Nothing works yet".
