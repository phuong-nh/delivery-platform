"""The saga. Reads the replies from Payments and Dispatch and moves the order on."""

import signal
import sys
import uuid

from psycopg import Connection
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from config import get_database_url
from consume import consume_loop
from messages import (
    AssignCourier,
    CourierAssigned,
    Delivered,
    DeliveryFailed,
    Message,
    NoCourierAvailable,
    OrderCancelled,
    OrderConfirmed,
    OrderDelivered,
    PaymentAuthorized,
    PaymentFailed,
    PaymentRefunded,
    PickedUp,
    RefundPayment,
    Reply,
)
from outbox import add_to_outbox

TOPICS = ["payments.events.v1", "dispatch.events.v1"]

# reply: (state the order must be in, state it moves to)
TRANSITIONS = {
    PaymentAuthorized: ("requested", "paid"),
    PaymentFailed: ("requested", "rejected"),
    CourierAssigned: ("paid", "assigned"),
    NoCourierAvailable: ("paid", "refunding"),
    PickedUp: ("assigned", "picked_up"),
    Delivered: ("picked_up", "delivered"),
    DeliveryFailed: ("picked_up", "refunding"),
    PaymentRefunded: ("refunding", "refunded"),
}
# The same, for a reply that arrives after timeouts.py gave up waiting. A payment
# that went through after all has to be refunded.
LATE_TRANSITIONS = {
    PaymentAuthorized: ("rejected", "refunding"),
}
REPLIES = {reply.__name__: reply for reply in TRANSITIONS}


def get_reason(reply: Reply) -> str | None:
    match reply:
        case PaymentFailed():
            return reply.failure_reason
        case DeliveryFailed():
            return reply.reason
        case NoCourierAvailable():
            return "No courier available"
    return None


def refund_for(order: dict) -> RefundPayment:
    return RefundPayment(
        order_id=order["id"],
        payment_id=order["payment_id"],
        amount_cents=order["order_value_cents"] + order["tip_cents"],
    )


def next_message(order: dict, reply: Reply) -> Message | None:
    order_id = order["id"]
    match reply:
        case PaymentAuthorized() if order["state"] == "refunding":  # late
            return refund_for(order)
        case PaymentAuthorized():
            return AssignCourier(
                order_id=order_id,
                fleet=order["fleet"],
                pickup_zone_id=order["pickup_zone_id"],
                dropoff_zone_id=order["dropoff_zone_id"],
                courier_pay_cents=order["courier_pay_cents"],
            )
        case NoCourierAvailable() | DeliveryFailed():
            return refund_for(order)
        case CourierAssigned():
            return OrderConfirmed(order_id=order_id, courier_id=reply.courier_id)
        case Delivered():
            return OrderDelivered(order_id=order_id, delivered_at=reply.delivered_at)
        case PaymentFailed() | PaymentRefunded():
            return OrderCancelled(
                order_id=order_id,
                reason=order["state_reason"],
                refunded=isinstance(reply, PaymentRefunded),
            )
    return None


def move_order(
    conn: Connection, reply: Reply, old_state: str, new_state: str
) -> dict | None:
    """Move the order, if it is still in old_state. Returns the updated row."""
    return (
        conn.cursor(row_factory=dict_row)
        .execute(
            """
            UPDATE orders
            SET state = %s,
                state_reason = coalesce(%s, state_reason),
                payment_id = coalesce(%s, payment_id),
                updated_at = now()
            WHERE id = %s AND state = %s
            RETURNING *
            """,
            (
                new_state,
                get_reason(reply),
                getattr(reply, "payment_id", None),
                reply.order_id,
                old_state,
            ),
        )
        .fetchone()
    )


def msg_process(pool, msg) -> None:
    headers = dict(msg.headers() or [])
    event_id = uuid.UUID(headers["id"].decode())
    event_type = headers["eventType"].decode()

    if event_type not in REPLIES:
        print(f"Unknown event type {event_type}. Skipping.")
        return

    reply = REPLIES[event_type].model_validate_json(msg.value())
    old_state, new_state = TRANSITIONS[type(reply)]

    with pool.connection() as conn, conn.transaction():
        row = conn.execute(
            """
            INSERT INTO processed_events (event_id)
            VALUES (%s)
            ON CONFLICT DO NOTHING
            RETURNING event_id
            """,
            (event_id,),
        ).fetchone()
        if row is None:
            print(f"Event {event_id} has already been processed. Skipping.")
            return

        order = move_order(conn, reply, old_state, new_state)
        if order is None and type(reply) in LATE_TRANSITIONS:
            old_state, new_state = LATE_TRANSITIONS[type(reply)]
            order = move_order(conn, reply, old_state, new_state)
        if order is None:
            expected = TRANSITIONS[type(reply)][0]
            print(f"Order {reply.order_id} is not {expected}. Skipping {event_type}.")
            return

        message = next_message(order, reply)
        if message is not None:
            add_to_outbox(conn, message)
        print(f"Order {reply.order_id}: {old_state} -> {new_state}")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    with ConnectionPool(get_database_url(), min_size=1, max_size=1) as pool:
        consume_loop(pool, TOPICS, msg_process)
