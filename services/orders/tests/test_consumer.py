import uuid

import pytest

ID = uuid.uuid4()
FIELDS = {
    "payment_id": ID,
    "courier_id": ID,
    "failure_reason": "Card declined",
    "delivered_at": "2026-01-21T08:30:00",
    "reason": "Nobody home",
}


@pytest.mark.parametrize(
    ("old_state", "reply", "new_state", "messages"),
    [
        ("requested", "PaymentAuthorized", "paid", ["AssignCourier"]),
        ("requested", "PaymentFailed", "rejected", ["OrderCancelled"]),
        ("paid", "CourierAssigned", "assigned", ["OrderConfirmed"]),
        ("paid", "NoCourierAvailable", "refunding", ["RefundPayment"]),
        ("assigned", "PickedUp", "picked_up", []),
        ("picked_up", "Delivered", "delivered", ["OrderDelivered"]),
        ("picked_up", "DeliveryFailed", "refunding", ["RefundPayment"]),
        ("refunding", "PaymentRefunded", "refunded", ["OrderCancelled"]),
        # Wrong state
        ("delivered", "PaymentAuthorized", "delivered", []),
        ("refunding", "CourierAssigned", "refunding", []),
        ("refunded", "Delivered", "refunded", []),
    ],
)
def test_reply(make_order, receive, state, sent, old_state, reply, new_state, messages):
    receive(reply, order_id=make_order(old_state), **FIELDS)

    assert state() == new_state
    assert sent() == messages


def test_same_event_twice_only_counts_once(conn, make_order, receive, sent):
    order_id = make_order("requested")

    receive("PaymentAuthorized", ID, order_id=order_id, payment_id=ID)
    # Otherwise the state check skips the second event
    conn.execute("UPDATE orders SET state = 'requested'")
    receive("PaymentAuthorized", ID, order_id=order_id, payment_id=ID)

    assert sent() == ["AssignCourier"]


def test_late_payment_is_refunded(conn, make_order, receive, state, sent):
    receive("PaymentAuthorized", order_id=make_order("rejected"), payment_id=ID)

    assert state() == "refunding"
    assert sent() == ["RefundPayment"]
    refund = conn.execute("SELECT payload FROM outbox").fetchone()[0]
    assert (refund["payment_id"], refund["amount_cents"]) == (str(ID), 1200)


def test_bad_message_is_an_error(receive):
    with pytest.raises(ValueError, match="order_id"):
        receive("PaymentAuthorized", order_id="not an ID", payment_id=ID)
