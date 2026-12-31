import uuid

import pytest

ORDER = uuid.UUID(int=1)
DECLINED_ORDER = uuid.UUID(int=20)  # the mock declines every 20th ID


@pytest.fixture(autouse=True)
def charges(monkeypatch):
    waits = []
    monkeypatch.setattr("time.sleep", waits.append)  # the mock sleeps once per charge
    return waits


@pytest.fixture
def payment(conn):
    return lambda: conn.execute(
        "SELECT id, status, amount_cents FROM payments"
    ).fetchone()


@pytest.fixture
def authorize(receive):
    return lambda order_id: receive(
        "AuthorizePayment", order_id=order_id, amount_cents=1200
    )


@pytest.fixture
def refund(receive, payment):
    return lambda event_id=None: receive(
        "RefundPayment",
        event_id,
        order_id=ORDER,
        payment_id=payment()[0],
        amount_cents=1200,
    )


@pytest.mark.parametrize(
    ("order_id", "status", "reply"),
    [
        (ORDER, "authorized", "PaymentAuthorized"),
        (DECLINED_ORDER, "failed", "PaymentFailed"),
    ],
)
def test_charge(conn, authorize, payment, order_id, status, reply):
    authorize(order_id)

    assert payment()[1:] == (status, 1200)
    [message] = conn.execute("SELECT type, payload['amount_cents'] FROM outbox")
    assert message == (reply, 1200)


def test_order_is_never_charged_twice(authorize, charges, sent):
    authorize(ORDER)
    authorize(ORDER)

    assert len(charges) == 1
    assert sent() == ["PaymentAuthorized"]


def test_payment_is_never_refunded_twice(authorize, refund, payment, sent):
    authorize(ORDER)
    refund()
    refund()

    assert payment()[1] == "refunded"
    assert sent() == ["PaymentAuthorized", "PaymentRefunded"]


def test_failed_payment_is_not_refunded(authorize, refund, payment, sent):
    authorize(DECLINED_ORDER)
    refund()

    assert payment()[1] == "failed"
    assert sent() == ["PaymentFailed"]


def test_same_event_twice_only_counts_once(conn, authorize, refund, sent):
    event_id = uuid.uuid4()
    authorize(ORDER)

    refund(event_id)
    # Otherwise the status check skips the second event
    conn.execute("UPDATE payments SET status = 'authorized'")
    refund(event_id)

    assert sent() == ["PaymentAuthorized", "PaymentRefunded"]
