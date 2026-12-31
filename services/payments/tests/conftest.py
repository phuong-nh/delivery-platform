import json
import uuid
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import psycopg
import pytest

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
