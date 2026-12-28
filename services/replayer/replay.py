"""Replays one day of TLC HVFHV trips. See docs/replayer.md.

Places each trip as an order, then acts as its courier: picks it up and delivers
it (or reports a failed delivery) through the Dispatch API.
"""

import argparse
import asyncio
import random
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from statistics import median

import httpx
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

# Only A and B have couriers (services/dispatch/seed.sql)
FLEETS = {"HV0003": "A", "HV0005": "B", "HV0002": "C", "HV0004": "D"}

COLUMNS = [
    "hvfhs_license_num",
    "request_datetime",
    "pickup_datetime",
    "dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "base_passenger_fare",
    "tips",
    "driver_pay",
]

ATTEMPTS = 4


def read_rows(path: Path, day: date) -> list[dict]:
    """Rows that may belong to the day, each with its row number in the file."""
    start = datetime.combine(day, datetime.min.time())
    # Wider than the day: an adjusted trip is placed before its pickup
    low, high = start - timedelta(days=1), start + timedelta(days=2)

    rows, offset = [], 0
    for batch in pq.ParquetFile(path).iter_batches(columns=COLUMNS):
        table = pa.Table.from_batches([batch]).append_column(
            "row_number", pa.array(range(offset, offset + batch.num_rows))
        )
        offset += batch.num_rows
        requested = table["request_datetime"]
        rows += table.filter(
            pc.and_(
                pc.greater_equal(requested, pa.scalar(low, requested.type)),
                pc.less(requested, pa.scalar(high, requested.type)),
            )
        ).to_pylist()
    return rows


def to_cents(amount: float) -> int:
    return round(amount * 100)


def build_orders(rows: list[dict], day: date, source: str) -> tuple[list[dict], int]:
    """Turn trip rows into order requests, sorted by placed_at.

    Returns the orders and the number of rows skipped as invalid.
    """
    waits = [
        (row["pickup_datetime"] - row["request_datetime"]).total_seconds()
        for row in rows
        if row["request_datetime"].date() == day
        and row["pickup_datetime"] >= row["request_datetime"]
    ]
    median_wait = timedelta(seconds=median(waits) if waits else 0)

    orders, skipped = [], 0
    for row in rows:
        requested_at = row["request_datetime"]
        adjusted = row["pickup_datetime"] < requested_at
        placed_at = row["pickup_datetime"] - median_wait if adjusted else requested_at
        if placed_at.date() != day:
            continue

        fleet = FLEETS.get(row["hvfhs_license_num"])
        value = to_cents(row["base_passenger_fare"])
        pay = to_cents(row["driver_pay"])
        zones = (row["PULocationID"], row["DOLocationID"])
        if (
            fleet is None
            or value <= 0
            or pay < 0
            or not all(1 <= z <= 265 for z in zones)
        ):
            skipped += 1
            continue

        orders.append(
            {
                "source_trip_id": f"{source}:{row['row_number']}",
                "fleet": fleet,
                "pickup_zone_id": zones[0],
                "dropoff_zone_id": zones[1],
                "order_value_cents": value,
                "tip_cents": max(0, to_cents(row["tips"])),
                "courier_pay_cents": pay,
                "placed_at": placed_at,
                "requested_at": requested_at,
                "time_adjusted": adjusted,
                # For the courier, not part of the order request
                "pickup_at": row["pickup_datetime"],
                "dropoff_at": max(row["dropoff_datetime"], row["pickup_datetime"]),
            }
        )
    orders.sort(key=lambda order: order["placed_at"])
    return orders, skipped


async def place_order(client, url, order, key, counts) -> str | None:
    """Send the order. Returns its ID, or None if it could not be sent."""
    body = {
        field: value
        for field, value in order.items()
        if field not in ("pickup_at", "dropoff_at")
    } | {
        "placed_at": order["placed_at"].isoformat(),
        "requested_at": order["requested_at"].isoformat(),
    }
    for attempt in range(1, ATTEMPTS + 1):
        try:
            response = await client.post(
                url, json=body, headers={"Idempotency-Key": key}
            )
        except httpx.TransportError as error:
            problem = repr(error)
        else:
            if response.status_code == 202:
                counts["accepted"] += 1
                return response.json()["order_id"]
            problem = f"HTTP {response.status_code}: {response.text[:200]}"
            if response.status_code < 500:  # a retry won't help
                break
        if attempt < ATTEMPTS:
            counts["retries"] += 1
            await asyncio.sleep(2 ** (attempt - 1))
    counts["failed"] += 1
    print(f"Failed to send {key}: {problem}")
    return None


async def sleep_until(due: float) -> None:
    await asyncio.sleep(max(0, due - time.monotonic()))


async def report_step(client, slots, url, body, give_up_after) -> str:
    """Post a courier step, retrying for give_up_after seconds.

    Dispatch answers 409 while the order is not ready for the step: no courier
    yet, or never. Returns "done", "not_ready" or "error".
    """
    give_up = time.monotonic() + give_up_after
    delay, unsure = 1, False
    while True:
        try:
            async with slots:
                status = (await client.post(url, json=body)).status_code
        except httpx.TransportError as error:
            status, problem = None, repr(error)
        else:
            problem = f"HTTP {status}"

        # A 409 after a lost response means the first try got through
        if status == 202 or (status == 409 and unsure):
            return "done"
        if status is None or status >= 500:
            unsure = True
        elif status != 409:
            break
        if time.monotonic() >= give_up:
            if status == 409:
                return "not_ready"
            break
        await asyncio.sleep(delay)
        delay = min(delay * 2, 15)
    print(f"Courier step failed, {url}: {problem}")
    return "error"


async def courier(client, slots, order_id, order, key, schedule, counts) -> None:
    """Pick up and deliver at the trip's times, on the replay clock."""
    url = f"{schedule['dispatch_url']}/v1/orders/{order_id}"

    await sleep_until(schedule["clock"](order["pickup_at"]))
    result = await report_step(
        client,
        slots,
        f"{url}/pickups",
        {"picked_up_at": order["pickup_at"].isoformat()},
        schedule["assign_wait"],
    )
    if result != "done":
        counts["never_assigned" if result == "not_ready" else "courier_errors"] += 1
        return
    counts["picked_up"] += 1

    # If the pickup was late, the drive still takes as long as it did
    drive = (order["dropoff_at"] - order["pickup_at"]).total_seconds()
    await sleep_until(
        max(
            schedule["clock"](order["dropoff_at"]),
            time.monotonic() + drive / schedule["speed"],
        )
    )

    dropoff = order["dropoff_at"].isoformat()
    # Seeded by the key, so the same trips fail when a run is repeated
    fails = random.Random(key).random() < schedule["failure_rate"]
    if fails:
        step, body = "failures", {"failed_at": dropoff, "reason": "Injected failure"}
    else:
        step, body = "deliveries", {"delivered_at": dropoff}
    result = await report_step(
        client, slots, f"{url}/{step}", body, schedule["assign_wait"]
    )
    if result != "done":
        counts["courier_errors"] += 1
        return
    counts["delivery_failed" if fails else "delivered"] += 1


async def replay(
    orders, url, dispatch_url, speed, run_id, concurrency, failure_rate, assign_wait
) -> dict:
    counts = dict.fromkeys(
        [
            "accepted",
            "failed",
            "retries",
            "picked_up",
            "delivered",
            "delivery_failed",
            "never_assigned",
            "courier_errors",
        ],
        0,
    )
    order_slots = asyncio.Semaphore(concurrency)
    courier_slots = asyncio.Semaphore(concurrency)
    tasks = set()
    first = orders[0]["placed_at"]
    start = time.monotonic()

    def clock(trip_time: datetime) -> float:
        """When a trip time happens on the replay clock."""
        return start + (trip_time - first).total_seconds() / speed

    schedule = {
        "clock": clock,
        "speed": speed,
        "dispatch_url": dispatch_url.rstrip("/"),
        "failure_rate": failure_rate,
        "assign_wait": assign_wait,
    }
    sent, behind = 0, 0.0

    async def progress():
        while True:
            await asyncio.sleep(5)
            print(
                f"{sent}/{len(orders)} sent ({behind:.1f}s behind schedule), "
                f"{counts['picked_up']} picked up, {counts['delivered']} delivered, "
                f"{counts['delivery_failed']} delivery failed, "
                f"{counts['never_assigned']} never assigned"
            )

    def client():
        return httpx.AsyncClient(
            timeout=10, limits=httpx.Limits(max_connections=concurrency)
        )

    # Separate clients, so courier calls don't hold up new orders
    async with client() as order_client, client() as courier_client:

        async def run_trip(order, key):
            try:
                order_id = await place_order(order_client, url, order, key, counts)
            finally:
                order_slots.release()
            if order_id is not None:
                await courier(
                    courier_client,
                    courier_slots,
                    order_id,
                    order,
                    key,
                    schedule,
                    counts,
                )

        reporter = asyncio.create_task(progress())
        for order in orders:
            due = clock(order["placed_at"])
            await sleep_until(due)
            await order_slots.acquire()  # waits here if the API can't keep up
            behind = time.monotonic() - due

            key = (
                f"{run_id}:{order['source_trip_id']}"
                if run_id
                else order["source_trip_id"]
            )
            task = asyncio.create_task(run_trip(order, key))
            tasks.add(task)
            task.add_done_callback(tasks.discard)
            sent += 1
        await asyncio.gather(*tasks)
        reporter.cancel()

    counts["seconds"] = round(time.monotonic() - start, 1)
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--file", type=Path, required=True, help="TLC HVFHV Parquet file"
    )
    parser.add_argument(
        "--date", type=date.fromisoformat, required=True, help="YYYY-MM-DD"
    )
    parser.add_argument(
        "--speed", type=float, default=1.0, help="10 = ten times faster"
    )
    parser.add_argument("--url", default="http://localhost:8000/v1/orders")
    parser.add_argument("--dispatch-url", default="http://localhost:8001")
    parser.add_argument(
        "--failure-rate", type=float, default=0.01, help="share of failed deliveries"
    )
    parser.add_argument(
        "--assign-wait",
        type=float,
        default=300,
        help="seconds to keep trying a pickup before giving up",
    )
    parser.add_argument("--start-hour", type=int, default=0, choices=range(24))
    parser.add_argument(
        "--minutes", type=float, help="only orders from the first minutes of the hour"
    )
    parser.add_argument("--limit", type=int, help="send at most this many orders")
    parser.add_argument("--run-id", help="prefix for idempotency keys, to replay again")
    parser.add_argument(
        "--concurrency", type=int, default=50, help="requests in flight"
    )
    args = parser.parse_args()
    if args.speed <= 0 or args.concurrency < 1 or (args.limit or 1) < 1:
        parser.error("--speed, --concurrency and --limit must be positive")
    if not 0 <= args.failure_rate <= 1:
        parser.error("--failure-rate must be between 0 and 1")

    orders, skipped = build_orders(
        read_rows(args.file, args.date), args.date, args.file.stem
    )
    start = datetime.combine(args.date, datetime.min.time()) + timedelta(
        hours=args.start_hour
    )
    end = start + timedelta(minutes=args.minutes or 24 * 60)
    orders = [o for o in orders if start <= o["placed_at"] < end][: args.limit]
    if not orders:
        parser.error(f"no orders for {args.date} in {args.file}")

    span = (orders[-1]["placed_at"] - orders[0]["placed_at"]).total_seconds()
    print(
        f"{len(orders)} orders, {skipped} invalid rows skipped in the day, "
        f"placed over about {span / args.speed:.0f}s at {args.speed}x"
    )
    counts = asyncio.run(
        replay(
            orders,
            args.url,
            args.dispatch_url,
            args.speed,
            args.run_id,
            args.concurrency,
            args.failure_rate,
            args.assign_wait,
        )
    )
    print(counts)


if __name__ == "__main__":
    main()
