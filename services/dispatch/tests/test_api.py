import uuid

import pytest

ORDER = uuid.uuid4()
TIME = "2026-01-21T08:30:00"
BODY = {
    "picked_up_at": TIME,
    "delivered_at": TIME,
    "failed_at": TIME,
    "reason": "Nobody home",
}


@pytest.fixture
def post(client):
    return lambda step: client.post(f"/v1/orders/{ORDER}/{step}", json=BODY).status_code


@pytest.mark.parametrize(
    ("step", "event_type"),
    [("deliveries", "Delivered"), ("failures", "DeliveryFailed")],
)
def test_courier_is_free_after_the_trip(courier, assign, post, sent, step, event_type):
    assign(ORDER)

    assert post("pickups") == 202
    assert courier.status() == "busy"
    assert post(step) == 202
    assert courier.status() == "available"
    assert sent() == ["CourierAssigned", "PickedUp", event_type]


def test_delivery_before_pickup_is_refused(courier, assign, post):
    assign(ORDER)

    assert post("deliveries") == 409
    assert courier.status() == "busy"


def test_second_pickup_is_refused(courier, assign, post, sent):
    assign(ORDER)

    assert post("pickups") == 202
    assert post("pickups") == 409
    assert sent() == ["CourierAssigned", "PickedUp"]


def test_pickup_without_a_courier_is_refused(post):
    assert post("pickups") == 409
