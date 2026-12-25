# Delivery Platform

Backend for a food delivery app, something like Wolt. I don't have real food orders, so I'm using NYC Uber and Lyft trips as orders.

## Current state

Working: Orders, Payments, Dispatch and the order saga (Orders is the orchestrator, driven by a transition table), with timeouts for orders that get no reply. Each of the three has its own outbox relayed to Kafka by Debezium, skips duplicate events with `processed_events`, and sends bad messages to a dead-letter topic.

There is also a replayer that runs one day of trips at any speed-up: it places the orders, then picks up and delivers them, with a few failed deliveries.

Not built: Notifications (schema only), the api-gateway and Terraform/Kubernetes. There are no tests yet. Protobuf is the chosen schema format, but messages are still JSON.

How to run it is in [CLAUDE.md](CLAUDE.md#running-it).

I'm doing this to practise backend stuff, mostly what happens when there's a lot of traffic and a service goes down in the middle of an order.

Planning to use Kafka, Postgres, Redis and Kubernetes. Payments and couriers are mocked.

## Data

[TLC trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), "High Volume For-Hire Vehicle" files, Jan to Oct 2026.
