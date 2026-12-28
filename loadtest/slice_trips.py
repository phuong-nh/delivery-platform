"""Cut a time window out of a TLC file as the replayer can't fit the whole one in memory on local machine."""

import sys
from datetime import datetime, timedelta

import pyarrow.parquet as pq

source, target, start, minutes = sys.argv[1:]
start = datetime.fromisoformat(start)

low = start - timedelta(hours=1)
high = start + timedelta(hours=1, minutes=float(minutes))

trips = pq.read_table(
    source, filters=[("request_datetime", ">=", low), ("request_datetime", "<", high)]
)
pq.write_table(trips, target)
