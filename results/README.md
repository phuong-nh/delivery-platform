# Load test results

I replayed trips from 2026-01-21 as orders, with everything running on one Azure VM (4 vCPU, 16 GB). I ran the 5x tests twice and the others once.

One Orders consumer is too slow. At 5x, going from 1 to 4 consumers took the median time to get a courier from around 40 s to 2.8 s.

| | [1x](2026-12-29_053325) | [10x](2026-12-29_071836) |
| --- | --- | --- |
| Trips | 08:00 to 08:05 | 07:00 to 09:00 |
| Payments consumers | 1 | 4 |
| Orders consumers | 1 | 1 |
| Orders | 4,074 | 90,613 |
| Orders per second | 13.6 | 117.2 |
| Got a courier | 94.7% | 21.3% |
| Median time to get a courier | 2.6 s | 82.5 s |
| Timed out | 0 | 69,891 (77%) |
| CPU | 7% | 68% |

## What happened at 10x

The Orders consumer could not keep up. It handles one message at a time, about 187 per second, but around 268 were coming in. The queue got to 62,165 messages while Payments and Dispatch were fine.

It only used 13% of a core, so it is probably just waiting on Postgres most of the time.

- Payments replied in time but Orders read it too late, so 39,824 orders were charged after they were already rejected. 23,971 orders were still waiting for a refund at the end.
- 1,624 orders were refunded and still delivered. This is the late pickup case in [saga.md](../docs/saga.md).
- The replayer was almost at its limit too and ended 52 s behind, so it was more like 9x.

## With 4 Orders consumers

These replay the same two hours as the 10x test, but at 5x. I only changed the number of Orders consumers.

| | 1 consumer ([first](2026-12-29_093713), [second](2026-12-29_145511)) | 4 consumers ([first](2026-12-29_100522), [second](2026-12-29_152321)) |
| --- | --- | --- |
| Median time to get a courier | 47.6 s, 38.3 s | 2.8 s, 2.8 s |
| 95% got one within | 191.9 s, 231.2 s | 3.6 s, 3.7 s |
| Got a courier | 91.7%, 87.3% | 95.0%, 94.9% |
| Timed out | 0, 1,802 | 0, 0 |
| Longest Orders queue | 23,344, 27,764 | 1,366, 1,414 |
| CPU | 55%, 56% | 57%, 58% |

The times only count orders that got a courier. With 4 consumers the other 5% had their card declined, so nothing was lost to the queue.

I also ran [10x with 4 consumers](2026-12-29_090445). Timeouts went from 69,891 to 0 and the median from 82.5 s to 3.8 s. Only 67.1% got a courier though, since 25,211 orders were refunded because no courier was free. I think this comes from the replayer. It ended 129 s behind, so orders were delivered late and the couriers stayed busy.
