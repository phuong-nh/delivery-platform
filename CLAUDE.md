# CLAUDE.md

Backend for a food delivery platform, using NYC Uber/Lyft trips (TLC "High Volume For-Hire Vehicle" files) as stand-in orders. The aim is to practise an orchestrated saga over Kafka and see what happens under load and when services fail mid-order. Payments and couriers are mocked.

## Current state

Most of `docs/` describes the target design. What exists in code:

| Part | State |
|---|---|
| Orders API (`services/orders/main.py`, FastAPI) | `POST /v1/orders`: stores the order and writes `OrderPlaced` and `AuthorizePayment` to the outbox |
| Saga (`services/orders/consumer.py`) | Built. Reads payment and dispatch replies and moves the order using the `TRANSITIONS` table |
| Saga timeouts (`services/orders/timeouts.py`) | Built, a separate process. Values and reasons in `docs/saga.md` |
| Payments (`services/payments`) | Built. Consumes `AuthorizePayment` and `RefundPayment`; the charge is mocked (about 5% fail) |
| Dispatch (`services/dispatch`) | Built. Consumer assigns couriers; `api.py` takes pickups, deliveries and failures |
| Outboxes | One Debezium connector each for orders, payments and dispatch (`deploy/debezium/`) |
| Duplicates | `processed_events` in all three consumers |
| Dead letters | `<topic>.dlq` for the command and reply topics. Only bad messages (`ValueError`, `KeyError`) go there; other errors stop the consumer |
| Notifications (Go) | `schema.sql` only |
| Replayer (`services/replayer`) | Built. Places orders, then acts as their courier: pickups, deliveries and injected delivery failures |
| api-gateway (Go), Redis/Valkey, Terraform/Kubernetes | Not started |
| Protobuf | Kept as the schema format, not implemented yet: messages are JSON from Pydantic models |

There are no tests, linter or CI yet.

## Layout

- `compose.yaml`: Postgres 18, Redpanda (Kafka API) and Kafka Connect with Debezium. Services run on the host, not in Compose.
- `deploy/postgres/init.sql`: one database and one login role per service.
- `deploy/debezium/`: one outbox connector config per service, and `register.sh` to register them.
- `deploy/topics.txt`, `deploy/aiven/`, `compose.aiven.yaml`: the same setup against Aiven Postgres and Kafka.
- `services/<name>/schema.sql`: tables for that service's database.
- `services/<name>/messages.py`: Pydantic models for the messages a service sends and receives. Write outgoing ones with `add_to_outbox`.
- `services/<name>/config.py`, `consume.py`: Kafka and database settings, and the consume loop with its DLQ. Each service has its own copy.
- `docs/`: design docs. `services.md` (service map), `saga.md` (sequence), `states.md` (order states), `events.md` (message contracts), `replayer.md` (trip-to-order mapping), `adr.md` (decisions).
- `raw_data/2026/fhvhv_tripdata_2026-MM.parquet`: Jan to Oct 2026, about 4.8 GB, gitignored. The data dictionary PDF is in `raw_data/`.

## Running it

This machine uses `podman` and `podman-compose`; there is no `docker`, `psql` or `rpk` on the host, so use the ones in the containers. Run everything from the repo root.

`.env` is gitignored and must set `POSTGRESQL_PORT`. Use 5433 to match the default `DATABASE_URL` in `services/orders/main.py`.

```bash
# Infrastructure
podman-compose up -d

# Schemas are not applied automatically, and must exist before the connectors are registered
for s in orders payments dispatch; do
  podman exec -i postgres psql -U $s -d $s < services/$s/schema.sql
done
podman exec -i postgres psql -U dispatch -d dispatch < services/dispatch/seed.sql

# Register or update the Debezium connectors
deploy/debezium/register.sh

# One venv per service: orders, payments, dispatch
python3 -m venv services/orders/.venv
services/orders/.venv/bin/pip install -r services/orders/requirements.txt

# Each in its own terminal
services/orders/.venv/bin/uvicorn main:app --app-dir services/orders --reload --port 8000
services/orders/.venv/bin/python services/orders/consumer.py
services/orders/.venv/bin/python services/orders/timeouts.py
services/payments/.venv/bin/python services/payments/main.py
services/dispatch/.venv/bin/python services/dispatch/main.py
services/dispatch/.venv/bin/uvicorn api:app --app-dir services/dispatch --port 8001
```

Replay a day of trips (needs the Orders API, Dispatch API and consumers running):

```bash
python3 -m venv services/replayer/.venv
services/replayer/.venv/bin/pip install -r services/replayer/requirements.txt
services/replayer/.venv/bin/python services/replayer/replay.py \
  --file raw_data/2026/fhvhv_tripdata_2026-01.parquet --date 2026-01-21 --speed 1
```

`--start-hour` and `--limit` cut the run down. The idempotency key is `<file name>:<row number>`, so replaying the same trips on the same database creates nothing (the courier steps then report `never_assigned`); pass `--run-id` to make new orders.

`--failure-rate` (default 0.01) is the share of deliveries reported as failed. The seed has 200 couriers, far fewer than a full day needs; add more with:

```bash
podman exec postgres psql -U dispatch -d dispatch -c "INSERT INTO couriers (fleet) SELECT fleet FROM unnest(ARRAY['A','B']) AS fleet, generate_series(1, 5000)"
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

- **Order creation:** the design has the gateway calling Orders over gRPC, with idempotency keys in Redis. Today Orders takes REST directly and keeps the keys in Postgres. Pickups and deliveries also go straight to Dispatch over REST.
- **Messages:** JSON, not Protobuf yet.
- **Delivery failure:** `states.md` has `FailedDelivery` between `PickedUp` and `Refunding`; the saga goes straight to `refunding`.
