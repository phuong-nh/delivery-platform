import sys
import time
import uuid
from collections import Counter

import httpx2
import psycopg

ORDERS = 10
TIMEOUT_SECONDS = 120
TIME = "2026-01-21T08:00:00"
ORDER = {
    "source_trip_id": "full-check",
    "fleet": "A",
    "pickup_zone_id": 1,
    "dropoff_zone_id": 2,
    "order_value_cents": 1000,
    "tip_cents": 200,
    "courier_pay_cents": 700,
    "placed_at": TIME,
    "requested_at": TIME,
}
STEPS = {"assigned": "pickups", "picked_up": "deliveries"}
FINISHED = {("delivered", None), ("rejected", "Card declined")}


def place_order(client):
    response = client.post(
        "http://localhost:8000/v1/orders",
        json=ORDER,
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    return response.raise_for_status().json()["order_id"]


def main():
    with (
        httpx2.Client() as client,
        psycopg.connect("postgresql://orders:orders@localhost:5433/orders") as conn,
    ):
        conn.autocommit = True
        order_ids = [place_order(client) for _ in range(ORDERS)]
        for _ in range(TIMEOUT_SECONDS):
            orders = conn.execute(
                "SELECT id, state, state_reason FROM orders WHERE id = ANY(%s::uuid[])",
                (order_ids,),
            ).fetchall()
            ends = Counter((state, reason) for _, state, reason in orders)
            if ends.keys() <= FINISHED:
                break
            for order_id, state, _ in orders:
                if state in STEPS:
                    client.post(
                        f"http://localhost:8001/v1/orders/{order_id}/{STEPS[state]}",
                        json={"picked_up_at": TIME, "delivered_at": TIME},
                    )
            time.sleep(1)

    print(ends)
    if not ends.keys() <= FINISHED or ("delivered", None) not in ends:
        sys.exit("Not every order finished, or none was delivered")


if __name__ == "__main__":
    main()
