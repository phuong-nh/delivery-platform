import pytest

ORDER = {
    "source_trip_id": "t1",
    "fleet": "A",
    "pickup_zone_id": 1,
    "dropoff_zone_id": 2,
    "order_value_cents": 1000,
    "tip_cents": 200,
    "courier_pay_cents": 700,
    "placed_at": "2026-01-21T08:00:00",
    "requested_at": "2026-01-21T08:00:00",
}


@pytest.fixture
def post(client):
    return lambda order: client.post(
        "/v1/orders", json=order, headers={"Idempotency-Key": "k1"}
    )


def test_same_idempotency_key_creates_one_order(post, sent):
    first, second = post(ORDER), post(ORDER)

    assert first.status_code == second.status_code == 202
    assert first.json() == second.json()
    assert sent() == ["OrderPlaced", "AuthorizePayment"]


def test_payment_includes_the_tip(post, conn):
    post(ORDER)

    payment = conn.execute(
        "SELECT payload FROM outbox WHERE type = 'AuthorizePayment'"
    ).fetchone()[0]
    assert payment["amount_cents"] == 1200


def test_order_without_a_value_is_refused(post, sent):
    assert post(ORDER | {"order_value_cents": 0}).status_code == 422
    assert sent() == []
