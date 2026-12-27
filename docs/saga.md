# Saga

```mermaid
sequenceDiagram
    participant R as Replayer
    participant G as api-gateway
    participant O as Orders (orchestrator)
    participant P as Payments
    participant D as Dispatch
    R->>G: POST /v1/orders
    G->>O: create order (gRPC)
    O-->>G: order_id
    G-->>R: 202 with order_id
    O->>P: AuthorizePayment
    alt payment failed
        P-->>O: PaymentFailed
        Note over O: Rejected
    else payment ok
        P-->>O: PaymentAuthorized
        Note over O: Paid
        O->>D: AssignCourier
        alt no courier
            D-->>O: NoCourierAvailable
            O->>P: RefundPayment
            P-->>O: PaymentRefunded
        else courier found
            D-->>O: CourierAssigned
            alt pickup failed or timed out
                O->>D: CancelAssignment
                O->>P: RefundPayment
                P-->>O: PaymentRefunded
            else picked up
                R->>G: POST /v1/orders/{id}/pickups
                G->>D: pickup (gRPC)
                D-->>O: PickedUp
                alt delivery failed
                    R->>G: report failure (injected)
                    G->>D: failure (gRPC)
                    D-->>O: DeliveryFailed
                    O->>P: RefundPayment
                    P-->>O: PaymentRefunded
                else delivered
                    R->>G: POST /v1/orders/{id}/deliveries
                    G->>D: delivery (gRPC)
                    D-->>O: Delivered
                end
            end
        end
    end
```

## Timeouts

`services/orders/timeouts.py` checks every 5 seconds for orders that have been in a state too long. The times are wall-clock, so they do not scale with the replay speed.

| Stuck in | Waiting on | Default | Variable | What happens |
| --- | --- | --- | --- | --- |
| `requested` | Payments | 120 s | `PAYMENT_TIMEOUT` | `rejected`, `OrderCancelled` |
| `paid` | Dispatch | 120 s | `DISPATCH_TIMEOUT` | `refunding`, `CancelAssignment` and `RefundPayment` |
| `assigned` | pickup | 30 min | `PICKUP_TIMEOUT` | `refunding`, `CancelAssignment` and `RefundPayment` |
| `refunding` | Payments | 5 min | `REFUND_RESEND` | stays, `RefundPayment` is sent again |
| `picked_up` | delivery | none | | the courier has the food, so there is no safe automatic action |

- 120 s: a healthy reply takes a second or two (the mock charge is 0.1 to 1 s, plus the outbox relay). This leaves room for a service to restart without cancelling good orders.
- 30 min: a pickup depends on a courier travelling, so it takes minutes.
- 5 min: an order is not called refunded without a reply. Payments ignores a second refund of the same payment, so asking again is safe. It also sends nothing back for it, so if `PaymentRefunded` itself is lost, the order stays `refunding` and needs a person.

A timeout does not mean the other service did nothing:

- **Late payment:** `PaymentAuthorized` for a `rejected` order moves it to `refunding` and refunds it. `OrderCancelled` is sent a second time once refunded, with `refunded` true.
- **Late courier:** `CancelAssignment` has the same key as `AssignCourier`, so Dispatch reads it afterwards and frees the courier. Orders skips the late reply.
- **Late pickup:** if the order was picked up before the cancel arrived, the assignment is kept. The order is refunded even though it may still be delivered.

A backlog looks the same as an outage. When orders arrive faster than a consumer handles them, they time out while still in the queue.

