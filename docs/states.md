# States

```mermaid
stateDiagram-v2
    [*] --> Requested: checkout submitted
    Requested --> Paid: payment succeeded
    Requested --> Rejected: payment failed
    Paid --> Assigned: courier assigned
    Paid --> Refunding: no courier found
    Assigned --> PickedUp: picked up
    Assigned --> Refunding: pickup failed or timed out
    PickedUp --> Delivered: delivered
    PickedUp --> FailedDelivery: delivery failed
    FailedDelivery --> Refunding: refund requested
    Refunding --> Refunded: refund done
    Rejected --> [*]
    Delivered --> [*]
    Refunded --> [*]
```
