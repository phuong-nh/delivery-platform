import json
import uuid
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import psycopg
import pytest
from fastapi.testclient import TestClient

import main
from config import get_database_url
from consumer import msg_process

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
    monkeypatch.setattr(main, "pool", pool)
    return TestClient(main.app)


@pytest.fixture
def make_order(conn):
    def make(state, age=0):
        return conn.execute(
            """
            INSERT INTO orders (idempotency_key, source_trip_id, state, state_reason,
                payment_id, fleet, pickup_zone_id, dropoff_zone_id, order_value_cents,
                tip_cents, courier_pay_cents, placed_at, requested_at, updated_at)
            VALUES ('k1', 't1', %s, 'Test', uuidv7(), 'A', 1, 2, 1000, 200, 700,
                '2026-01-21', '2026-01-21', now() - make_interval(secs => %s))
            RETURNING id
            """,
            (state, age),
        ).fetchone()[0]

    return make


@pytest.fixture
def state(conn):
    return lambda: conn.execute("SELECT state FROM orders").fetchone()[0]
