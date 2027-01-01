# CLAUDE.md

Backend for a food delivery platform, using NYC Uber/Lyft trips (TLC "High Volume For-Hire Vehicle" files) as orders. The aim is to practise an orchestrated saga over Kafka and see what happens under load and when services fail mid-order. Payments and couriers are mocked.

## Current state

`docs/` mostly describes the target design. What exists:

| Part | State |
|---|---|
| Orders API (`services/orders/main.py`) | `POST /v1/orders` stores the order and writes `OrderPlaced` and `AuthorizePayment` to the outbox |
| Saga (`services/orders/consumer.py`) | Moves orders on payment and dispatch replies, using `TRANSITIONS` |
| Saga timeouts (`services/orders/timeouts.py`) | Separate process, see `docs/saga.md` |
| Payments (`services/payments`) | Charges and refunds. The charge is mocked: 0.1 to 1 s, 5% fail |
| Dispatch (`services/dispatch`) | `main.py` assigns couriers, `api.py` takes pickups, deliveries and failures |
| Replayer (`services/replayer`) | Places orders, then picks up and delivers them |
| Notifications (Go) | `schema.sql` only |
| Tests | `services/<name>/tests` for Orders, Payments and Dispatch, and `tests/full_check.py` for all of them together |
| api-gateway (Go), Redis/Valkey, Protobuf, Kubernetes | Not started |

## Layout

- `compose.yaml`: Postgres 18, Redpanda (Kafka API) and Debezium.
- `compose.services.yaml`: the six service processes in containers, used together with `compose.yaml`. Separate because `loadtest/run.py` starts everything in `compose.yaml` and runs the services on the host.
- `compose.aiven.yaml`, `deploy/aiven/`: the same with Postgres and Kafka on Aiven.
- `deploy/postgres/init.sql`: one database and login role per service.
- `deploy/debezium/`: one outbox connector per service, and `register.sh`.
- `deploy/azure/`: Terraform for one Azure VM, and `loadtest.sh` to run the load test on it.
- `.github/workflows/loadtest.yml`: the same from GitHub, started by hand on `main`. Creates a VM, uploads the results and deletes the VM.
- `.github/workflows/ci.yml`: `ruff`, Terraform checks, the tests and the full check. On `main` it also pushes the images to `ghcr.io/phuong-nh/delivery-<service>:<commit>`.
- `ruff.toml`, `requirements-dev.txt`: linter settings, and the tools for linting and testing.
- `loadtest/`: replays the same trips at several speeds and measures them. Uses its own containers and writes to `results/`.
- `services/<name>/`: `schema.sql`, `messages.py` (Pydantic models), `config.py` and `consume.py` (consume loop with DLQ). Each service has its own copy. Orders, Payments and Dispatch also have a `Dockerfile`: one image per service, and the command picks the process.
- `results/`: one folder per run, `README.md` with the write-up, and `private/` (gitignored) for notes.
- `docs/`: `services.md`, `saga.md`, `states.md`, `events.md`, `replayer.md` (trip-to-order mapping), `adr.md` (decisions).
- `raw_data/2026/fhvhv_tripdata_2026-MM.parquet`: Jan to Oct 2026, 4.8 GB, gitignored.

## Running it

Run everything from the repo root. This machine has `podman` and `podman-compose`, but no `docker`, `psql` or `rpk`: use the ones in the containers. `.env` must set `POSTGRESQL_PORT=5433`, which the defaults in `config.py` expect.

```bash
# Setup
for s in orders payments dispatch replayer; do
  python3 -m venv services/$s/.venv
  services/$s/.venv/bin/pip install -r services/$s/requirements.txt
done

# Infrastructure. The tables must exist before the connectors are registered
podman-compose up -d
for s in orders payments dispatch; do
  podman exec -i postgres psql -U $s -d $s < services/$s/schema.sql
done
podman exec -i postgres psql -U dispatch -d dispatch < services/dispatch/seed.sql
# Consumers crash if their topics don't exist
podman exec redpanda rpk topic create -p 6 $(cat deploy/topics.txt)
deploy/debezium/register.sh

# Services in containers
podman-compose -f compose.yaml -f compose.services.yaml up -d --build

# Or on the host, one terminal each
services/orders/.venv/bin/uvicorn main:app --app-dir services/orders --reload --port 8000
services/orders/.venv/bin/python services/orders/consumer.py
services/orders/.venv/bin/python services/orders/timeouts.py
services/payments/.venv/bin/python services/payments/main.py
services/dispatch/.venv/bin/python services/dispatch/main.py
services/dispatch/.venv/bin/uvicorn api:app --app-dir services/dispatch --port 8001
```

| Service | From the host | Between containers |
|---|---|---|
| Postgres | `localhost:5433` | `postgres:5432` |
| Kafka API | `localhost:19092` | `redpanda:9092` |
| Kafka Connect | `localhost:8083` | `connect:8083` |

- `init.sql` only runs on an empty volume.
- `podman-compose down -v` deletes the databases, topics and connectors. Redo the infrastructure steps afterwards.
- Re-running a `schema.sql` is safe but does not change existing tables. There is no migration tool.

Place one order:

```bash
curl -i localhost:8000/v1/orders -H 'Content-Type: application/json' -H 'Idempotency-Key: k1' \
  -d '{"source_trip_id":"t1","fleet":"B","pickup_zone_id":1,"dropoff_zone_id":2,"order_value_cents":1000,"tip_cents":0,"courier_pay_cents":700,"placed_at":"2026-01-21T08:00:00","requested_at":"2026-01-21T08:00:00"}'
podman exec postgres psql -U orders -d orders -c 'select id, state, state_reason from orders'
podman exec redpanda rpk topic consume orders.events.v1
```

Replay a day of trips:

```bash
services/replayer/.venv/bin/python services/replayer/replay.py \
  --file raw_data/2026/fhvhv_tripdata_2026-01.parquet --date 2026-01-21 --speed 1
```

- `--start-hour`, `--minutes` and `--limit` shorten it. `--failure-rate` is the share of failed deliveries (default 0.01).
- Replaying the same trips creates no new orders unless you pass a new `--run-id`.
- The seed has 200 couriers, too few for a full day. Add more:

```bash
podman exec postgres psql -U dispatch -d dispatch -c "INSERT INTO couriers (fleet) SELECT fleet FROM unnest(ARRAY['A','B']) AS fleet, generate_series(1, 5000)"
```

Lint and test. The tests need Postgres, and roll back everything they do. Run them inside the service's folder, since the services have files with the same names:

```bash
services/orders/.venv/bin/pip install -r requirements-dev.txt
services/orders/.venv/bin/ruff check && services/orders/.venv/bin/ruff format --check
(cd services/orders && .venv/bin/python -m pytest)
```

The full check needs everything running, and leaves 10 orders in the local databases:

```bash
services/orders/.venv/bin/python tests/full_check.py
```

Load test, about an hour for 1x, 2x and 5x. Stop the normal stack first, since it uses the same ports:

```bash
services/orders/.venv/bin/python loadtest/run.py
```

`--stop payments` kills the Payments consumers for 30 s halfway through. `unfinished` and `wrong_payments` in the results should then be 0.

The same on an Azure VM, which costs money until destroyed. `TRIPS_MONTH` must match `--date`:

```bash
cp deploy/azure/terraform.tfvars.example deploy/azure/terraform.tfvars    # set your IP and SSH key
export ARM_SUBSCRIPTION_ID=$(az account show --query id -o tsv)
terraform -chdir=deploy/azure init
terraform -chdir=deploy/azure apply
SSH_KEY_FILE=<private key> TRIPS_MONTH=2026-01 deploy/azure/loadtest.sh --speeds 1 --minutes 5
terraform -chdir=deploy/azure destroy
```

## How it fits together

Orders sends commands to Payments and Dispatch on `*.commands.v1`, and they reply on `*.events.v1`. Services do not read each other's databases. IDs from another service are plain columns without foreign keys.

**Outbox.** A service writes its state change and outgoing message in one Postgres transaction with `add_to_outbox`, and never publishes its messages to Kafka directly. Debezium maps the row:

| Outbox column | Becomes |
|---|---|
| `aggregatetype` | Topic. The connector adds `.v1`, so store `orders.events` |
| `aggregateid` | Message key, always the order ID |
| `type` | `eventType` header |
| `id` | `id` header, used as the event ID |
| `payload` | Message value, as JSON |

**Duplicates.** Delivery is at least once. Consumers insert the event ID into `processed_events` in the same transaction as their work, and skip IDs already there. Notifications will use `UNIQUE (subscription_id, event_id)` in `deliveries` instead.

**Dead letters.** Bad messages (`ValueError`, `KeyError`) go to `<topic>.dlq`. Other errors stop the consumer.

**Idempotent orders.** `Idempotency-Key` is required and unique. A repeated key returns the original order ID with 202 and writes no events. The body is not compared.

## Conventions

- Money is integer cents, in `_cents` fields.
- Trip times (`placed_at`, `requested_at`, `picked_up_at`, `delivered_at`) are New York local time: `timestamp` in SQL, `NaiveDatetime` in Pydantic. System times are `timestamptz`.
- About 1.3% of Jan and Feb trips have a pickup before the request. Their `placed_at` is adjusted and `time_adjusted` is true.
- IDs are UUIDv7 from Postgres (`uuidv7()`, needs Postgres 18).
- States are snake_case in SQL and PascalCase in the docs. Event types are always PascalCase.
- SQL is written by hand with psycopg 3 and a sync connection pool. No ORM.
- `requirements.txt` is a full `pip freeze` of the service's venv, without what `requirements-dev.txt` adds.

## Where the code differs from the docs

- There is no gateway: clients call Orders and Dispatch over REST, and idempotency keys are in Postgres, not Redis.
- Messages are JSON, not Protobuf.
- A failed delivery goes straight from `picked_up` to `refunding`, without `FailedDelivery`.
