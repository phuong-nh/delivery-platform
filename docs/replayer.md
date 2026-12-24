## Trips picked up before they were requested

About 1.3% of trips in January and February 2026 (548,379 rows) have `pickup_datetime` earlier than `request_datetime`. 71% of those have a request time exactly on a 5-minute mark, compared with under 1% of other rows, so they are probably scheduled rides.

Transform into valid data:

- `placed_at` = `pickup_datetime` minus the median wait of normal rows. For all other trips, `placed_at` = `request_datetime`.
- The replayer sorts and sends by `placed_at`.
- The event keeps the original `request_datetime` and a `time_adjusted` flag.

## Replay speed

One busy day of January 2026, at 1x, 2x, 5x and 10x until the consumer lag keeps growing. A full week is too much for a small machine.

## Data transformation

```mermaid
flowchart TD
    File[(fhvhv_tripdata_2026-01.parquet<br/>one busy day)] --> Read[Read rows, set placed_at, sort by placed_at]
    Read --> Clock[Replay clock, speed is a setting]

    subgraph Map[Transform: trip row to order request]
        direction TB
        A1[placed_at: from request_datetime<br/>or adjusted, see above]
        A2[PULocationID / DOLocationID: actual<br/>pickup and dropoff zones]
        A3[base fare, tips: actual<br/>order value and tip]
        A4[driver_pay: actual<br/>courier payout]
        A5["hvfhs_license_num: mapped to provider (ABCD)"]
        K1[idempotency key: generated per trip]
    end

    Clock --> Map
    Map -->|POST /v1/orders at placed_at| Gateway[api-gateway]
    Gateway -.->|202 with order_id| Later[Replayer keeps order_id,<br/>pickup_datetime, dropoff_datetime]
    Later -->|pickup call at pickup time<br/>delivery call at dropoff time| Gateway
```
