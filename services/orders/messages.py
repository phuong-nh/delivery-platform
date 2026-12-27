"""Messages Orders sends and receives. The contracts are in docs/events.md.

The class name is the event type. The event ID is the outbox row's ID, and
Debezium puts both in the Kafka headers, so neither is in the payload.
"""

import uuid
from datetime import UTC, datetime
from typing import Annotated, ClassVar, Literal

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    NaiveDatetime,
    NonNegativeInt,
    PositiveInt,
)

NonEmptyStr = Annotated[str, Field(min_length=1)]
ZoneId = Annotated[int, Field(ge=1, le=265)]  # TLC taxi zones


class Message(BaseModel):
    model_config = ConfigDict(extra="forbid")

    topic: ClassVar[str]

    order_id: uuid.UUID
    schema_version: PositiveInt = 1
    occurred_at: AwareDatetime = Field(default_factory=lambda: datetime.now(UTC))
    producer: Literal["orders"] = "orders"


class OrderPlaced(Message):
    topic = "orders.events"

    source_trip_id: NonEmptyStr
    fleet: NonEmptyStr
    pickup_zone_id: ZoneId
    dropoff_zone_id: ZoneId
    placed_at: NaiveDatetime  # NY local
    requested_at: NaiveDatetime  # NY local
    time_adjusted: bool
    order_value_cents: PositiveInt
    tip_cents: NonNegativeInt
    currency: Literal["USD"] = "USD"


class AuthorizePayment(Message):
    topic = "payments.commands"

    amount_cents: PositiveInt  # order value + tip
    currency: Literal["USD"] = "USD"


class RefundPayment(Message):
    topic = "payments.commands"

    payment_id: uuid.UUID
    amount_cents: PositiveInt
    currency: Literal["USD"] = "USD"


class AssignCourier(Message):
    topic = "dispatch.commands"

    fleet: NonEmptyStr
    pickup_zone_id: ZoneId
    dropoff_zone_id: ZoneId
    courier_pay_cents: NonNegativeInt


class CancelAssignment(Message):
    topic = "dispatch.commands"

    reason: str


class OrderConfirmed(Message):
    topic = "orders.events"

    courier_id: uuid.UUID


class OrderDelivered(Message):
    topic = "orders.events"

    delivered_at: NaiveDatetime  # NY local


class OrderCancelled(Message):
    topic = "orders.events"

    reason: str
    refunded: bool


class Reply(BaseModel):
    """Base for messages Orders receives."""

    model_config = ConfigDict(extra="ignore")

    order_id: uuid.UUID


class PaymentAuthorized(Reply):
    payment_id: uuid.UUID


class PaymentFailed(Reply):
    failure_reason: str


class PaymentRefunded(Reply):
    pass


class CourierAssigned(Reply):
    courier_id: uuid.UUID


class NoCourierAvailable(Reply):
    pass


class PickedUp(Reply):
    pass


class Delivered(Reply):
    delivered_at: NaiveDatetime


class DeliveryFailed(Reply):
    reason: str
