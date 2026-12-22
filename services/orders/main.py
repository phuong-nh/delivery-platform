import os
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Header
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool
from pydantic import BaseModel, NaiveDatetime

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://orders:orders@localhost:5433/orders")

pool = ConnectionPool(DATABASE_URL, open=False)


@asynccontextmanager
async def lifespan(app: FastAPI):
    pool.open(wait=True)
    yield
    pool.close()


app = FastAPI(title="orders", lifespan=lifespan)


class OrderRequest(BaseModel):
    source_trip_id: str
    fleet: str
    pickup_zone_id: int
    dropoff_zone_id: int
    order_value_cents: int
    tip_cents: int
    courier_pay_cents: int
    placed_at: NaiveDatetime
    requested_at: NaiveDatetime
    time_adjusted: bool = False


class OrderAccepted(BaseModel):
    order_id: uuid.UUID


@app.post("/v1/orders", status_code=202)
def create_order(order: OrderRequest, idempotency_key: str = Header()) -> OrderAccepted:
    with pool.connection() as conn, conn.transaction():
        row = conn.execute(
            """
            INSERT INTO orders (idempotency_key, source_trip_id, fleet, pickup_zone_id,
                dropoff_zone_id, order_value_cents, tip_cents, courier_pay_cents,
                placed_at, requested_at, time_adjusted)
            VALUES (%(idempotency_key)s, %(source_trip_id)s, %(fleet)s, %(pickup_zone_id)s,
                %(dropoff_zone_id)s, %(order_value_cents)s, %(tip_cents)s, %(courier_pay_cents)s,
                %(placed_at)s, %(requested_at)s, %(time_adjusted)s)
            ON CONFLICT (idempotency_key) DO NOTHING
            RETURNING id
            """,
            {**order.model_dump(), "idempotency_key": idempotency_key},
        ).fetchone()

        if row is None:
            row = conn.execute(
                "SELECT id FROM orders WHERE idempotency_key = %s", (idempotency_key,)
            ).fetchone()
            return OrderAccepted(order_id=row[0])

        order_id = row[0]
        payload = {**order.model_dump(mode="json"), "order_id": str(order_id), "currency": "USD"}
        conn.execute(
            "INSERT INTO outbox (aggregatetype, aggregateid, type, payload)"
            " VALUES ('orders.events', %s, 'OrderPlaced', %s)",
            (order_id, Jsonb(payload)),
        )
    return OrderAccepted(order_id=order_id)
