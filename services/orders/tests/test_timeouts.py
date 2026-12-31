import pytest

from timeouts import expire


@pytest.mark.parametrize(
    ("old_state", "new_state", "messages"),
    [
        ("requested", "rejected", ["OrderCancelled"]),
        ("paid", "refunding", ["CancelAssignment", "RefundPayment"]),
        ("assigned", "refunding", ["CancelAssignment", "RefundPayment"]),
        ("refunding", "refunding", ["RefundPayment"]),
    ],
)
def test_overdue_order(pool, make_order, state, sent, old_state, new_state, messages):
    make_order(old_state, age=121)

    assert expire(pool, old_state, 120) == 1
    assert expire(pool, old_state, 120) == 0

    assert state() == new_state
    assert sent() == messages


def test_order_that_is_not_overdue(pool, make_order):
    make_order("requested", age=119)

    assert expire(pool, "requested", 120) == 0
