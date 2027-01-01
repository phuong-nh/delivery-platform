import os
import re
from pathlib import Path

import psycopg
from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import OffsetSpec

PARTITIONS = 6
READS = {
    "orders": ["payments.events.v1", "dispatch.events.v1"],
    "payments": ["payments.commands.v1"],
    "dispatch": ["dispatch.commands.v1"],
}
WRITES = {
    "orders": ["orders.events.v1", "payments.commands.v1", "dispatch.commands.v1"],
    "payments": ["payments.events.v1"],
    "dispatch": ["dispatch.events.v1"],
}

PAYMENTS = {
    "rejected": {None, "failed"},
    "paid": {"authorized"},
    "assigned": {"authorized"},
    "picked_up": {"authorized"},
    "delivered": {"authorized"},
    "refunding": {"authorized", "refunded"},
    "refunded": {"refunded"},
}


def connect(service):
    return psycopg.connect(
        f"postgresql://{service}:{service}@localhost:5433/{service}", autocommit=True
    )


def count_messages(kafka):
    latest = {
        TopicPartition(topic, partition): OffsetSpec.latest()
        for topics in WRITES.values()
        for topic in topics
        for partition in range(PARTITIONS)
    }
    counts = {}
    for partition, future in kafka.list_offsets(latest).items():
        offset = future.result().offset
        counts[partition.topic] = counts.get(partition.topic, 0) + offset
    return counts


def count_processed(kafka, service):
    group = ConsumerGroupTopicPartitions(f"{service}-service")
    [future] = kafka.list_consumer_group_offsets([group]).values()
    return sum(max(0, p.offset) for p in future.result().topic_partitions)


def take_sample(kafka, databases):
    [(placed, waiting)] = databases["orders"].execute("""
        SELECT count(*), count(*) FILTER (WHERE state IN ('requested', 'paid'))
        FROM orders
        """)
    sample = {"orders_placed": placed, "orders_waiting": waiting}

    outbox = {
        service: conn.execute("SELECT count(*) FROM outbox").fetchone()[0]
        for service, conn in databases.items()
    }
    messages = count_messages(kafka)
    for service in databases:
        written = sum(messages[topic] for topic in READS[service])
        sample[f"lag_{service}"] = max(0, written - count_processed(kafka, service))
    for service in databases:
        sent = sum(messages[topic] for topic in WRITES[service])
        sample[f"unsent_outbox_{service}"] = max(0, outbox[service] - sent)

    cpu = [int(t) for t in Path("/proc/stat").read_text().split("\n")[0].split()[1:9]]
    busy = sum(cpu) - cpu[3] - cpu[4]  # idle and iowait
    sample["cpu_seconds"] = busy / os.sysconf("SC_CLK_TCK") / os.cpu_count()
    memory = re.search(r"MemAvailable:\s+(\d+)", Path("/proc/meminfo").read_text())
    sample["free_memory_mb"] = int(memory[1]) // 1024
    return sample


def find_growing(samples, orders_per_second):
    """Queues that kept growing in the second half, with more than 15s of orders in it."""
    half = samples[len(samples) // 2 :]
    first, last = half[0], half[-1]
    seconds = last["seconds"] - first["seconds"]
    growing = {}
    for queue in first:
        if len(half) < 3 or not queue.startswith(("lag_", "unsent_")):
            continue
        growth = (last[queue] - first[queue]) / seconds
        if growth > 0.1 * orders_per_second and last[queue] > 15 * orders_per_second:
            growing[queue] = round(growth, 1)
    return growing


def count_wrong_payments(databases):
    orders = databases["orders"].execute(
        "SELECT id, state FROM orders WHERE state != 'requested'"
    )
    payments = dict(
        databases["payments"].execute("SELECT order_id, status FROM payments")
    )
    return sum(payments.get(order) not in PAYMENTS[state] for order, state in orders)


def find_recovery(samples):
    stopped = [i for i, sample in enumerate(samples) if sample["stopped"]]
    if not stopped:
        return "not stopped"
    first, last = stopped[0], stopped[-1]
    waiting_before = max(s["orders_waiting"] for s in samples[:first][-12:])
    for sample in samples[last + 1 :]:
        if sample["orders_waiting"] <= waiting_before:
            return round(sample["seconds"] - samples[first]["seconds"])
    return "never"


def summarize(samples, databases):
    orders_db = databases["orders"]
    orders, seconds = orders_db.execute("""
        SELECT count(*), extract(epoch FROM max(created_at) - min(created_at))::float
        FROM orders
        """).fetchone()
    states = orders_db.execute("""
        SELECT concat_ws(': ', state, state_reason), count(*)
        FROM orders GROUP BY 1 ORDER BY 2 DESC
        """).fetchall()
    [(unfinished,)] = orders_db.execute("""
        SELECT count(*) FROM orders WHERE state IN ('requested', 'paid', 'refunding')
        """)
    got_courier, p50, p95 = orders_db.execute("""
        SELECT count(*),
            percentile_cont(0.5) WITHIN GROUP (ORDER BY seconds),
            percentile_cont(0.95) WITHIN GROUP (ORDER BY seconds)
        FROM (
            SELECT extract(epoch FROM outbox.created_at - orders.created_at) AS seconds
            FROM orders JOIN outbox ON aggregateid = orders.id
            WHERE type = 'OrderConfirmed'
        )
        """).fetchone()

    sending = [sample for sample in samples if sample["sending"]]
    first, last = sending[0], sending[-1]
    cpu = (last["cpu_seconds"] - first["cpu_seconds"]) / (
        last["seconds"] - first["seconds"]
    )
    return {
        "orders": orders,
        "orders_per_second": round(orders / seconds, 1),
        "got_courier": f"{got_courier / orders:.1%}",
        "seconds_to_courier_p50": round(p50, 1),
        "seconds_to_courier_p95": round(p95, 1),
        "timed_out": sum(count for state, count in states if "timed out" in state),
        "unfinished": unfinished,
        "wrong_payments": count_wrong_payments(databases),
        "recovery_seconds": find_recovery(samples),
        "growing_queues": find_growing(sending, orders / seconds) or "none",
        "cpu": f"{cpu:.0%}",
        "min_free_memory_mb": min(sample["free_memory_mb"] for sample in samples),
        "states": dict(states),
    }
