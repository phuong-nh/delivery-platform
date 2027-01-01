# Delivery Platform

Backend for a food delivery app, something like Wolt. I don't have real food orders, so I'm using NYC Uber and Lyft trips as orders.

I'm doing this to practise backend stuff, mostly what happens when there's a lot of traffic and a service goes down in the middle of an order.

## Current state

**Working**

- Orders, Payments and Dispatch, in Python with Postgres and Kafka. Payments and couriers are mocked.
- Order saga run by Orders, with timeouts for missing replies.
- An outbox per service, sent to Kafka by Debezium. Duplicate events are skipped and bad messages go to a dead-letter topic.
- Replayer that places a day of trips as orders at any speed, then picks up and delivers them.
- Container images for the three services.
- Load test, on this machine or on an Azure VM created with Terraform. Results are in [results/](results/README.md).
- CI with a linter, tests for each service, and a check that sends 10 orders through all of them.

**Not built yet:** Notifications, api-gateway, Redis, Protobuf and Kubernetes.

Design docs are in [docs/](docs/).

## Running it

Needs Python 3.12, `podman` and `podman-compose`.

```bash
echo "POSTGRESQL_PORT=5433" > .env
for s in orders payments dispatch replayer; do
  python3 -m venv services/$s/.venv
  services/$s/.venv/bin/pip install -r services/$s/requirements.txt
done

podman-compose up -d
for s in orders payments dispatch; do
  podman exec -i postgres psql -U $s -d $s < services/$s/schema.sql
done
podman exec -i postgres psql -U dispatch -d dispatch < services/dispatch/seed.sql
podman exec redpanda rpk topic create -p 6 $(cat deploy/topics.txt)
deploy/debezium/register.sh
```

Then start the services in containers:

```bash
podman-compose -f compose.yaml -f compose.services.yaml up -d --build
```

Or without containers, each in its own terminal:

```bash
services/orders/.venv/bin/uvicorn main:app --app-dir services/orders --port 8000
services/orders/.venv/bin/python services/orders/consumer.py
services/orders/.venv/bin/python services/orders/timeouts.py
services/payments/.venv/bin/python services/payments/main.py
services/dispatch/.venv/bin/python services/dispatch/main.py
services/dispatch/.venv/bin/uvicorn api:app --app-dir services/dispatch --port 8001
```

Download a month of trips (see Data) into `raw_data/2026/` and replay some:

```bash
services/replayer/.venv/bin/python services/replayer/replay.py \
  --file raw_data/2026/fhvhv_tripdata_2026-01.parquet --date 2026-01-21 --limit 100
```

To load test, stop everything above and run `services/orders/.venv/bin/python loadtest/run.py`. `deploy/azure/` runs the same test on a temporary VM, by hand or with the "Load test" workflow on GitHub.

To run the tests of a service, keep Postgres running:

```bash
services/orders/.venv/bin/pip install -r requirements-dev.txt
cd services/orders && .venv/bin/python -m pytest
```

`tests/full_check.py` sends 10 orders through the running services and checks that they all finish.

## Data

[TLC trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), "High Volume For-Hire Vehicle" files, Jan to Oct 2026.
