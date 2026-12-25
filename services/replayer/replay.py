"""Replays one day of TLC HVFHV trips as orders. See docs/replayer.md."""

import argparse
import asyncio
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
            }
        )
    orders.sort(key=lambda order: order["placed_at"])
    return orders, skipped


async def send(client, url, order, key, counts) -> None:
    body = order | {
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
                return
            problem = f"HTTP {response.status_code}: {response.text[:200]}"
            if response.status_code < 500:  # a retry won't help
                break
        if attempt < ATTEMPTS:
            counts["retries"] += 1
            await asyncio.sleep(2 ** (attempt - 1))
    counts["failed"] += 1
    print(f"Failed to send {key}: {problem}")


async def replay(orders, url, speed, run_id, concurrency) -> dict:
    counts = {"accepted": 0, "failed": 0, "retries": 0}
    slots = asyncio.Semaphore(concurrency)
    tasks = set()
    first = orders[0]["placed_at"]
    start = last_report = time.monotonic()

    def done(task):
        tasks.discard(task)
        slots.release()

    async with httpx.AsyncClient(
        timeout=10, limits=httpx.Limits(max_connections=concurrency)
    ) as client:
        for sent, order in enumerate(orders, start=1):
            due = start + (order["placed_at"] - first).total_seconds() / speed
            await asyncio.sleep(max(0, due - time.monotonic()))
            await slots.acquire()  # waits here if the API can't keep up

            key = (
                f"{run_id}:{order['source_trip_id']}"
                if run_id
                else order["source_trip_id"]
            )
            task = asyncio.create_task(send(client, url, order, key, counts))
            tasks.add(task)
            task.add_done_callback(done)

            now = time.monotonic()
            if now - last_report >= 5:
                last_report = now
                print(
                    f"{sent}/{len(orders)} sent, {counts['failed']} failed, "
                    f"trip time {order['placed_at']:%H:%M:%S}, "
                    f"{now - due:.1f}s behind schedule"
                )
        await asyncio.gather(*tasks)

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
    parser.add_argument("--start-hour", type=int, default=0, choices=range(24))
    parser.add_argument("--limit", type=int, help="send at most this many orders")
    parser.add_argument("--run-id", help="prefix for idempotency keys, to replay again")
    parser.add_argument(
        "--concurrency", type=int, default=50, help="requests in flight"
    )
    args = parser.parse_args()
    if args.speed <= 0 or args.concurrency < 1 or (args.limit or 1) < 1:
        parser.error("--speed, --concurrency and --limit must be positive")

    orders, skipped = build_orders(
        read_rows(args.file, args.date), args.date, args.file.stem
    )
    orders = [o for o in orders if o["placed_at"].hour >= args.start_hour][: args.limit]
    if not orders:
        parser.error(f"no orders for {args.date} in {args.file}")

    span = (orders[-1]["placed_at"] - orders[0]["placed_at"]).total_seconds()
    print(
        f"{len(orders)} orders, {skipped} invalid rows skipped in the day, "
        f"about {span / args.speed:.0f}s at {args.speed}x"
    )
    counts = asyncio.run(
        replay(orders, args.url, args.speed, args.run_id, args.concurrency)
    )
    print(counts)


if __name__ == "__main__":
    main()
