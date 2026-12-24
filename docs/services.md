# Services

```mermaid
flowchart LR
    Replayer[Replayer - test tool] -->|REST| Gateway
    subgraph Company
        Gateway[api-gateway, Go<br/>idempotency keys in Redis]
        Order[Orders, Python<br/>owns orders + outbox]
        Payment[Payments, Python<br/>owns charges, refunds]
        Dispatch[Dispatch, Python<br/>owns couriers, assignments]
        Notify[Notifications, Go<br/>owns subscriptions, deliveries]
    end
    Gateway -->|gRPC| Order
    Gateway -->|gRPC| Dispatch
    Order -->|payments.commands.v1| Payment
    Payment -->|payments.events.v1| Order
    Order -->|dispatch.commands.v1| Dispatch
    Dispatch -->|dispatch.events.v1| Order
    Order -->|orders.events.v1| Notify
    Notify -->|signed webhook| Customer[Customer endpoint]
    Order -.->|cdc.orders.* via Debezium, week 2| Lakehouse[Project 2]
```
