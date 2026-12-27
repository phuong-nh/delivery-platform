"""Messages Dispatch sends and receives. The contracts are in docs/events.md."""

import uuid
from datetime import UTC, datetime
from typing import ClassVar, Literal

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    NaiveDatetime,
    NonNegativeInt,
)


class AssignCourier(BaseModel):
    model_config = ConfigDict(extra="ignore")

    order_id: uuid.UUID
    fleet: str
    pickup_zone_id: int
    dropoff_zone_id: int
    courier_pay_cents: NonNegativeInt


class CancelAssignment(BaseModel):
    model_config = ConfigDict(extra="ignore")

    order_id: uuid.UUID
    reason: str


class Message(BaseModel):
    model_config = ConfigDict(extra="forbid")

    topic: ClassVar[str] = "dispatch.events"

    order_id: uuid.UUID
    schema_version: int = 1
    occurred_at: AwareDatetime = Field(default_factory=lambda: datetime.now(UTC))
    producer: Literal["dispatch"] = "dispatch"


class CourierAssigned(Message):
    courier_id: uuid.UUID


class NoCourierAvailable(Message):
    pass


class PickedUp(Message):
    courier_id: uuid.UUID
    picked_up_at: NaiveDatetime  # NY local


class Delivered(Message):
    courier_id: uuid.UUID
    delivered_at: NaiveDatetime  # NY local
    courier_pay_cents: NonNegativeInt


class DeliveryFailed(Message):
    courier_id: uuid.UUID
    failed_at: NaiveDatetime  # NY local
    reason: str
