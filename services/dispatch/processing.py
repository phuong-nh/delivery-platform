import uuid

from psycopg import Connection

from messages import (
    AssignCourier,
    CancelAssignment,
    CourierAssigned,
    NoCourierAvailable,
)
from outbox import add_to_outbox


def assign_courier(conn: Connection, command: AssignCourier) -> None:
    existing = conn.execute(
        "SELECT id FROM assignments WHERE order_id = %s", (command.order_id,)
    ).fetchone()
    if existing is not None:
        print(f"Order {command.order_id} already has a courier. Skipping.")
        return

    courier = conn.execute(
        """
        UPDATE couriers SET status = 'busy'
        WHERE id = (
            SELECT id FROM couriers
            WHERE fleet = %s AND status = 'available'
            LIMIT 1
            FOR UPDATE SKIP LOCKED
        )
        RETURNING id
        """,
        (command.fleet,),
    ).fetchone()
    if courier is None:
        add_to_outbox(conn, NoCourierAvailable(order_id=command.order_id))
        return

    conn.execute(
        """
        INSERT INTO assignments (order_id, courier_id, pickup_zone_id,
            dropoff_zone_id, courier_pay_cents)
        VALUES (%s, %s, %s, %s, %s)
        """,
        (
            command.order_id,
            courier[0],
            command.pickup_zone_id,
            command.dropoff_zone_id,
            command.courier_pay_cents,
        ),
    )
    add_to_outbox(
        conn, CourierAssigned(order_id=command.order_id, courier_id=courier[0])
    )


def cancel_assignment(conn: Connection, command: CancelAssignment) -> None:
    """Free the courier, unless the order is already picked up."""
    row = conn.execute(
        """
        UPDATE assignments SET status = 'cancelled', updated_at = now()
        WHERE order_id = %s AND status = 'assigned'
        RETURNING courier_id
        """,
        (command.order_id,),
    ).fetchone()
    if row is None:
        print(f"Order {command.order_id} has no assignment to cancel. Skipping.")
        return
    conn.execute("UPDATE couriers SET status = 'available' WHERE id = %s", (row[0],))


HANDLERS = {
    "AssignCourier": (AssignCourier, assign_courier),
    "CancelAssignment": (CancelAssignment, cancel_assignment),
}


def msg_process(pool, msg) -> None:
    headers = dict(msg.headers() or [])
    event_id = uuid.UUID(headers["id"].decode())
    event_type = headers["eventType"].decode()

    if event_type not in HANDLERS:
        print(f"Unknown event type {event_type}. Skipping.")
        return

    model, handler = HANDLERS[event_type]
    command = model.model_validate_json(msg.value())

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
        handler(conn, command)
