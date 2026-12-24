"""Called by the replayer (or curl) when a courier picks up or delivers."""

import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from psycopg import Connection
from psycopg_pool import ConnectionPool
from pydantic import BaseModel, NaiveDatetime

from config import get_database_url
from messages import Delivered, DeliveryFailed, PickedUp
from outbox import add_to_outbox

pool = ConnectionPool(get_database_url(), min_size=1, max_size=4, open=False)


@asynccontextmanager
async def lifespan(app: FastAPI):
    pool.open(wait=True)
    yield
    pool.close()


app = FastAPI(title="dispatch", lifespan=lifespan)


class Pickup(BaseModel):
    picked_up_at: NaiveDatetime


class Delivery(BaseModel):
    delivered_at: NaiveDatetime


class Failure(BaseModel):
    failed_at: NaiveDatetime
    reason: str


def finish_assignment(conn: Connection, order_id, status, delivered_at=None):
    """Close the assignment and free the courier."""
    row = conn.execute(
        """
        UPDATE assignments SET status = %s, delivered_at = %s, updated_at = now()
        WHERE order_id = %s AND status = 'picked_up'
        RETURNING courier_id, courier_pay_cents
        """,
        (status, delivered_at, order_id),
    ).fetchone()
    if row is None:
        raise HTTPException(409, "Order is not picked up")
    conn.execute("UPDATE couriers SET status = 'available' WHERE id = %s", (row[0],))
    return row


@app.post("/v1/orders/{order_id}/pickups", status_code=202)
def pick_up(order_id: uuid.UUID, pickup: Pickup) -> None:
    with pool.connection() as conn, conn.transaction():
        row = conn.execute(
            """
            UPDATE assignments
            SET status = 'picked_up', picked_up_at = %s, updated_at = now()
            WHERE order_id = %s AND status = 'assigned'
            RETURNING courier_id
            """,
            (pickup.picked_up_at, order_id),
        ).fetchone()
        if row is None:
            raise HTTPException(409, "Order is not waiting for pickup")
        add_to_outbox(
            conn,
            PickedUp(
                order_id=order_id, courier_id=row[0], picked_up_at=pickup.picked_up_at
            ),
        )


@app.post("/v1/orders/{order_id}/deliveries", status_code=202)
def deliver(order_id: uuid.UUID, delivery: Delivery) -> None:
    with pool.connection() as conn, conn.transaction():
        courier_id, pay = finish_assignment(
            conn, order_id, "delivered", delivery.delivered_at
        )
        add_to_outbox(
            conn,
            Delivered(
                order_id=order_id,
                courier_id=courier_id,
                delivered_at=delivery.delivered_at,
                courier_pay_cents=pay,
            ),
        )


@app.post("/v1/orders/{order_id}/failures", status_code=202)
def fail(order_id: uuid.UUID, failure: Failure) -> None:
    with pool.connection() as conn, conn.transaction():
        courier_id, _ = finish_assignment(conn, order_id, "failed")
        add_to_outbox(
            conn,
            DeliveryFailed(
                order_id=order_id,
                courier_id=courier_id,
                failed_at=failure.failed_at,
                reason=failure.reason,
            ),
        )
