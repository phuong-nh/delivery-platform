import signal
import sys

from psycopg_pool import ConnectionPool

from config import get_database_url, get_workers
from consume import consume_loop
from processing import msg_process

if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    with ConnectionPool(get_database_url(), min_size=1, max_size=8) as pool:
        consume_loop(pool, ["payments.commands.v1"], msg_process, get_workers())
