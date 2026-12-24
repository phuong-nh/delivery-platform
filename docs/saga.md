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
