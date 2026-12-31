import random
import time
import uuid

from psycopg import Connection
from psycopg.types.json import Jsonb

from messages import (
    AuthorizePayment,
    Message,
    PaymentAuthorized,
    PaymentFailed,
    PaymentRefunded,
    RefundPayment,
)


def _event_id_from_message(msg) -> uuid.UUID:
    headers = msg.headers()
    if headers is None:
        raise ValueError("Message headers are missing")
    for key, value in headers:
        if key == "id":
            return uuid.UUID(value.decode())
    raise ValueError("Message does not contain an 'id' header")


def _event_type_from_message(msg) -> str:
    headers = msg.headers()
    if headers is None:
        raise ValueError("Message headers are missing")
    for key, value in headers:
        if key == "eventType":
            return value.decode()
    raise ValueError("Message does not contain a 'eventType' header")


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


def payment_process(payment_event: AuthorizePayment):
    # Simulate payment processing logic
    # In a real-world scenario, this would involve calling a payment gateway API

    # Same order, same answer, so a retry is safe (fail rate: 5%)
    success = payment_event.order_id.int % int(1 / 0.05) != 0
    wait_time = random.uniform(0.1, 1.0)

    time.sleep(wait_time)

    if success:
        return {"status": "authorized"}
    else:
        return {"status": "failed", "failure_reason": "Card declined"}


def save_payment(conn: Connection, command: AuthorizePayment, result: dict) -> None:
    row = conn.execute(
        """
        INSERT INTO payments (order_id, amount_cents, status, failure_reason)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (order_id) DO NOTHING
        RETURNING id
        """,
        (
            command.order_id,
            command.amount_cents,
            result["status"],
            result.get("failure_reason"),
        ),
    ).fetchone()
    if row is None:
        print(f"Order {command.order_id} already has a payment. Skipping.")
        return

    fields = {
        "order_id": command.order_id,
        "payment_id": row[0],
        "amount_cents": command.amount_cents,
        "currency": command.currency,
    }
    if result["status"] == "authorized":
        add_to_outbox(conn, PaymentAuthorized(**fields))
    else:
        add_to_outbox(
            conn, PaymentFailed(**fields, failure_reason=result["failure_reason"])
        )


def refund_payment(conn: Connection, command: RefundPayment) -> None:
    row = conn.execute(
        """
        UPDATE payments SET status = 'refunded', updated_at = now()
        WHERE id = %s AND status = 'authorized'
        RETURNING id
        """,
        (command.payment_id,),
    ).fetchone()
    if row is None:
        print(f"Payment {command.payment_id} can't be refunded. Skipping.")
        return

    add_to_outbox(
        conn,
        PaymentRefunded(
            order_id=command.order_id,
            payment_id=command.payment_id,
            amount_cents=command.amount_cents,
            currency=command.currency,
        ),
    )


COMMANDS = {
    "AuthorizePayment": AuthorizePayment,
    "RefundPayment": RefundPayment,
}


def msg_process(pool, msg) -> None:
    event_id = _event_id_from_message(msg)
    event_type = _event_type_from_message(msg)

    if event_type not in COMMANDS:
        print(f"Unknown event type {event_type}. Skipping.")
        return

    command = COMMANDS[event_type].model_validate_json(msg.value())

    result = None
    if isinstance(command, AuthorizePayment):
        with pool.connection() as conn:
            row = conn.execute(
                "SELECT 1 FROM payments WHERE order_id = %s",
                (command.order_id,),
            ).fetchone()
        if row is not None:
            print(f"Order {command.order_id} already has a payment. Skipping.")
            return

        result = payment_process(command)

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

        print(f"{event_type} for order {command.order_id}")
        if isinstance(command, AuthorizePayment):
            if result is None:
                raise RuntimeError("Payment processing returned no result")
            save_payment(conn, command, result)
        else:
            refund_payment(conn, command)
