import json
import uuid
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import psycopg
import pytest
from fastapi.testclient import TestClient

import api
from config import get_database_url
from processing import msg_process

SCHEMA = Path(__file__).parents[1] / "schema.sql"


@pytest.fixture
def conn():
    with psycopg.connect(get_database_url()) as conn:
        conn.execute("CREATE SCHEMA test; SET search_path TO test")
        conn.execute(SCHEMA.read_text())
        yield conn
        conn.rollback()


@pytest.fixture
def pool(conn):
    return SimpleNamespace(connection=lambda: nullcontext(conn))


@pytest.fixture
def receive(pool):
    def receive(event_type, event_id=None, **payload):
        event_id = str(event_id or uuid.uuid4())
        headers = [("id", event_id.encode()), ("eventType", event_type.encode())]
        value = json.dumps(payload, default=str)
        msg_process(pool, SimpleNamespace(headers=lambda: headers, value=lambda: value))

    return receive


@pytest.fixture
def sent(conn):
    return lambda: [t for (t,) in conn.execute("SELECT type FROM outbox ORDER BY id")]


@pytest.fixture
def client(pool, monkeypatch):
    monkeypatch.setattr(api, "pool", pool)
    return TestClient(api.app)


@pytest.fixture
def courier(conn):
    conn.execute("INSERT INTO couriers (fleet) VALUES ('A')")
    return SimpleNamespace(
        status=lambda: conn.execute("SELECT status FROM couriers").fetchone()[0]
    )


@pytest.fixture
def assign(receive):
    def assign(order_id, fleet="A", event_id=None):
        receive(
            "AssignCourier",
            event_id,
            order_id=order_id,
            fleet=fleet,
            pickup_zone_id=1,
            dropoff_zone_id=2,
            courier_pay_cents=700,
        )

    return assign
