from collections import deque
from concurrent.futures import ThreadPoolExecutor, wait

from confluent_kafka import Consumer, KafkaException, Producer

from config import get_kafka_config, get_kafka_consumer_config


def raise_on_error(err, _msg):
    if err is not None:
        raise KafkaException(err)


def send_to_dlq(producer, msg, error):
    print(f"Sending message to {msg.topic()}.dlq: {error!r}")
    producer.produce(
        f"{msg.topic()}.dlq",
        key=msg.key(),
        value=msg.value(),
        headers=(msg.headers() or []) + [("error", repr(error)), ("attempts", "1")],
        on_delivery=raise_on_error,
    )
    producer.flush()


def consume_loop(pool, topics, msg_process, workers):
    consumer = Consumer(get_kafka_consumer_config())
    producer = Producer(get_kafka_config())
    in_flight = deque()
    max_in_flight = workers * 2

    def finish_first():
        msg, future = in_flight[0]
        try:
            future.result()
        except (ValueError, KeyError) as error:
            send_to_dlq(producer, msg, error)
        consumer.store_offsets(msg)
        in_flight.popleft()

    def on_revoke(_consumer, _partitions):
        while in_flight:
            finish_first()

    with ThreadPoolExecutor(max_workers=workers) as executor:
        try:
            consumer.subscribe(topics, on_revoke=on_revoke)
            while True:
                while in_flight and in_flight[0][1].done():
                    finish_first()

                if len(in_flight) >= max_in_flight:
                    wait([in_flight[0][1]])
                    continue

                msg = consumer.poll(timeout=0.05 if in_flight else 1.0)
                if msg is None:
                    continue
                if msg.error():
                    raise KafkaException(msg.error())
                in_flight.append((msg, executor.submit(msg_process, pool, msg)))
        except Exception:
            in_flight.clear()
            executor.shutdown(cancel_futures=True)
            raise
        finally:
            consumer.close()
