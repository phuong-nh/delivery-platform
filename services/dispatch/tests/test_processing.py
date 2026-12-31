import uuid

ORDER, OTHER_ORDER = uuid.uuid4(), uuid.uuid4()


def test_order_gets_a_courier(courier, assign, sent):
    assign(ORDER)

    assert courier.status() == "busy"
    assert sent() == ["CourierAssigned"]


def test_courier_from_another_fleet_is_not_used(courier, assign, sent):
    assign(ORDER, fleet="B")

    assert courier.status() == "available"
    assert sent() == ["NoCourierAvailable"]


def test_courier_only_gets_one_order(courier, assign, sent):
    assign(ORDER)
    assign(OTHER_ORDER)

    assert sent() == ["CourierAssigned", "NoCourierAvailable"]


def test_order_only_gets_one_courier(courier, assign, sent):
    assign(ORDER)
    assign(ORDER)

    assert sent() == ["CourierAssigned"]


def test_same_event_twice_only_counts_once(conn, courier, assign, sent):
    event_id = uuid.uuid4()

    assign(ORDER, event_id=event_id)
    # Otherwise the assignment check skips the second event
    conn.execute("DELETE FROM assignments")
    assign(ORDER, event_id=event_id)

    assert sent() == ["CourierAssigned"]


def test_cancel_frees_the_courier(courier, assign, receive):
    assign(ORDER)
    receive("CancelAssignment", order_id=ORDER, reason="Timed out")

    assert courier.status() == "available"


def test_cancel_after_pickup_keeps_the_courier(conn, courier, assign, receive):
    assign(ORDER)
    conn.execute("UPDATE assignments SET status = 'picked_up'")
    receive("CancelAssignment", order_id=ORDER, reason="Timed out")

    assert courier.status() == "busy"
