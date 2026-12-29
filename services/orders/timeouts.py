"""Moves on orders that have waited too long for Payments or Dispatch.

A reply can still arrive after its timeout. consumer.py refunds a late
PaymentAuthorized, and CancelAssignment undoes a late courier.
"""

import signal
import sys
import time

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from config import get_database_url, get_timeouts
from consumer import refund_for
from messages import CancelAssignment, OrderCancelled
from outbox import add_to_outbox

# state the order is stuck in: (state it moves to, reason)
EXPIRY = {
    "requested": ("rejected", "Payment timed out"),
    "paid": ("refunding", "Courier assignment timed out"),
    "assigned": ("refunding", "Pickup timed out"),
    "refunding": ("refunding", None),  # no giving up: ask for the refund again
}
BATCH = 100


def messages_for(order: dict, old_state: str) -> list:
    order_id, reason = order["id"], order["state_reason"]
    match old_state:
        case "requested":
            return [OrderCancelled(order_id=order_id, reason=reason, refunded=False)]
        case "paid" | "assigned":
            return [
                CancelAssignment(order_id=order_id, reason=reason),
                refund_for(order),
            ]
        case "refunding":
            return [refund_for(order)]
    raise ValueError(f"No timeout for state {old_state}")


def expire(pool, old_state: str, timeout: float) -> int:
    """Move up to BATCH overdue orders on. Returns how many."""
    new_state, reason = EXPIRY[old_state]
    with pool.connection() as conn, conn.transaction():
        # SKIP LOCKED: a row the saga is updating right now is not overdue
        orders = (
            conn.cursor(row_factory=dict_row)
            .execute(
                """
                UPDATE orders
                SET state = %(new_state)s,
                    state_reason = coalesce(%(reason)s, state_reason),
                    updated_at = now()
                WHERE id IN (
                    SELECT id FROM orders
                    WHERE state = %(old_state)s
                        AND updated_at < now() - make_interval(secs => %(timeout)s)
                    ORDER BY updated_at
                    LIMIT %(batch)s
                    FOR UPDATE SKIP LOCKED
                )
                RETURNING *
                """,
                {
                    "old_state": old_state,
                    "new_state": new_state,
                    "reason": reason,
                    "timeout": timeout,
                    "batch": BATCH,
                },
            )
            .fetchall()
        )
        for order in orders:
            for message in messages_for(order, old_state):
                add_to_outbox(conn, message)
            print(f"Order {order['id']}: {old_state} -> {new_state} (timed out)")
    return len(orders)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    timeouts = get_timeouts()
    print(f"Timeouts in seconds: {timeouts}")
    with ConnectionPool(get_database_url(), min_size=1, max_size=1) as pool:
        while True:
            for state, timeout in timeouts.items():
                while expire(pool, state, timeout) == BATCH:
                    pass
            time.sleep(5)
