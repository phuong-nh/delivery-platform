# Events

Draft contracts, to be turned into Protobuf.

## Envelope (every message)

| Field | Where | Notes |
| --- | --- | --- |
| `event_id` | `id` header | UUIDv7, the outbox row's ID, used to skip duplicates |
| `event_type` | `eventType` header | name from the tables below |
| `order_id` | payload | also the message key on every topic |
| `schema_version` | payload | starts at 1 |
| `occurred_at` | payload | when our system emitted it, UTC |
| `producer` | payload | service name |

`traceparent` goes in the Kafka headers. Money is integer cents.

## Time

`occurred_at` is the real time during the run. `placed_at`, `requested_at`, `picked_up_at` and `delivered_at` are original trip times. Use the trip times for weather joins and delivery durations.

## Commands (sent by Orders)

| Command | Topic | Fields |
| --- | --- | --- |
| `AuthorizePayment` | `payments.commands.v1` | `amount_cents` (order value + tip), `currency` |
| `RefundPayment` | `payments.commands.v1` | `payment_id`, `amount_cents` |
| `AssignCourier` | `dispatch.commands.v1` | `fleet`, `pickup_zone_id`, `dropoff_zone_id`, `courier_pay_cents` |
| `CancelAssignment` | `dispatch.commands.v1` | `courier_id`, `reason` |

## Replies

| Event | Topic | Fields |
| --- | --- | --- |
| `PaymentAuthorized` | `payments.events.v1` | `payment_id`, `amount_cents` |
| `PaymentFailed` | `payments.events.v1` | `payment_id`, `amount_cents`, `failure_reason` |
| `PaymentRefunded` | `payments.events.v1` | `payment_id`, `amount_cents` |
| `CourierAssigned` | `dispatch.events.v1` | `courier_id` |
| `NoCourierAvailable` | `dispatch.events.v1` | none |
| `PickedUp` | `dispatch.events.v1` | `courier_id`, `picked_up_at` |
| `Delivered` | `dispatch.events.v1` | `courier_id`, `delivered_at`, `courier_pay_cents` |
| `DeliveryFailed` | `dispatch.events.v1` | `courier_id`, `failed_at`, `reason` |

## Order events (published by Orders)

| Event | Topic | Fields |
| --- | --- | --- |
| `OrderPlaced` | `orders.events.v1` | `source_trip_id`, `fleet`, `pickup_zone_id`, `dropoff_zone_id`, `placed_at`, `requested_at`, `time_adjusted`, `order_value_cents`, `tip_cents`, `currency` |
| `OrderConfirmed` | `orders.events.v1` | `courier_id` |
| `OrderDelivered` | `orders.events.v1` | `delivered_at` |
| `OrderCancelled` | `orders.events.v1` | `reason`, `refunded` |

## Dead letters

`<topic>.dlq`: the original message, the error and the attempt count.
