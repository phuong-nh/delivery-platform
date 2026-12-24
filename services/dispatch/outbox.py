from psycopg import Connection
from psycopg.types.json import Jsonb

from messages import Message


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
