from datetime import UTC, datetime
from typing import ClassVar, Literal
import uuid

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, PositiveInt


class Message(BaseModel):
    model_config = ConfigDict(extra="ignore")

    topic: ClassVar[str]

    order_id: uuid.UUID
    schema_version: PositiveInt = 1
    occurred_at: AwareDatetime = Field(default_factory=lambda: datetime.now(UTC))
    producer: Literal["payments"] = "payments"


class AuthorizePayment(Message):
    topic = "payments.commands"
    producer: Literal["orders"] = "orders"

    amount_cents: PositiveInt  # order value + tip
    currency: Literal["USD"] = "USD"


class RefundPayment(Message):
    topic = "payments.commands"
    producer: Literal["orders"] = "orders"

    payment_id: uuid.UUID
    amount_cents: PositiveInt
    currency: Literal["USD"] = "USD"


class PaymentEvent(Message):
    model_config = ConfigDict(extra="forbid")

    topic = "payments.events"
    amount_cents: PositiveInt
    currency: Literal["USD"] = "USD"
    payment_id: uuid.UUID


class PaymentAuthorized(PaymentEvent):
    pass


class PaymentFailed(PaymentEvent):
    failure_reason: str


class PaymentRefunded(PaymentEvent):
    pass
