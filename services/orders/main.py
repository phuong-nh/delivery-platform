import os
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Header
from psycopg import Connection
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool
from pydantic import BaseModel, NaiveDatetime, NonNegativeInt, PositiveInt

from messages import AuthorizePayment, Message, NonEmptyStr, OrderPlaced, ZoneId

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://orders:orders@localhost:5433/orders"
)

pool = ConnectionPool(DATABASE_URL, open=False)


@asynccontextmanager
async def lifespan(app: FastAPI):
    pool.open(wait=True)
    yield
    pool.close()


app = FastAPI(title="orders", lifespan=lifespan)


class OrderRequest(BaseModel):
    source_trip_id: NonEmptyStr
    fleet: NonEmptyStr
    pickup_zone_id: ZoneId
    dropoff_zone_id: ZoneId
    order_value_cents: PositiveInt
    tip_cents: NonNegativeInt
    courier_pay_cents: NonNegativeInt
    placed_at: NaiveDatetime
    requested_at: NaiveDatetime
    time_adjusted: bool = False


class OrderAccepted(BaseModel):
    order_id: uuid.UUID


def add_to_outbox(conn: Connection, message: Message) -> None:
    """Add a message to the outbox. Call inside transaction."""
    conn.execute(
        "INSERT INTO outbox (aggregatetype, aggregateid, type, payload)"
        " VALUES (%s, %s, %s, %s)",
        (
            message.topic,
            message.order_id,
            type(message).__name__,
            Jsonb(message.model_dump(mode="json")),
        ),
    )


@app.post("/v1/orders", status_code=202)
def create_order(
    order: OrderRequest, idempotency_key: str = Header(min_length=1)
) -> OrderAccepted:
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
        add_to_outbox(
            conn,
            OrderPlaced(
                order_id=order_id, **order.model_dump(exclude={"courier_pay_cents"})
            ),
        )
        add_to_outbox(
            conn,
            AuthorizePayment(
                order_id=order_id,
                amount_cents=order.order_value_cents + order.tip_cents,
            ),
        )
    return OrderAccepted(order_id=order_id)
