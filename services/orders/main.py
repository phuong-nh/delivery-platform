import uuid
from datetime import datetime

from fastapi import FastAPI, Header
from pydantic import BaseModel

app = FastAPI(title="orders")


class OrderRequest(BaseModel):
    source_trip_id: str
    fleet: str
    pickup_zone_id: int
    dropoff_zone_id: int
    order_value_cents: int
    tip_cents: int
    courier_pay_cents: int
    placed_at: datetime
    requested_at: datetime
    time_adjusted: bool = False


class OrderAccepted(BaseModel):
    order_id: uuid.UUID


@app.post("/v1/orders", status_code=202)
def create_order(order: OrderRequest, idempotency_key: str = Header()) -> OrderAccepted:
    return OrderAccepted(order_id=uuid.uuid4())
