# States

```mermaid
stateDiagram-v2
    [*] --> Requested: checkout submitted
    Requested --> Paid: payment succeeded
    Requested --> Rejected: payment failed or timed out
    Rejected --> Refunding: payment arrived after the timeout
    Paid --> Assigned: courier assigned
    Paid --> Refunding: no courier found or timed out
    Assigned --> PickedUp: picked up
    Assigned --> Refunding: pickup failed or timed out
    PickedUp --> Delivered: delivered
    PickedUp --> FailedDelivery: delivery failed
    FailedDelivery --> Refunding: refund requested
    Refunding --> Refunding: no reply, refund requested again
    Refunding --> Refunded: refund done
    Rejected --> [*]
    Delivered --> [*]
    Refunded --> [*]
```
