import os


def get_kafka_config():
    config = {
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    }
    if os.getenv("KAFKA_SASL_USERNAME"):
        config |= {
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "SCRAM-SHA-256",
            "sasl.username": os.environ["KAFKA_SASL_USERNAME"],
            "sasl.password": os.environ["KAFKA_SASL_PASSWORD"],
            "ssl.ca.location": os.environ["KAFKA_CA_FILE"],
        }
    return config


def get_kafka_consumer_config():
    return get_kafka_config() | {
        "group.id": "orders-service",
        "auto.offset.reset": "earliest",
        "enable.auto.offset.store": False,
    }


def get_database_url():
    return os.getenv(
        "ORDERS_DATABASE_URL", "postgresql://orders:orders@localhost:5433/orders"
    )


def get_timeouts():
    """Seconds an order may stay in a state. See docs/saga.md."""
    return {
        "requested": float(os.getenv("PAYMENT_TIMEOUT", "120")),
        "paid": float(os.getenv("DISPATCH_TIMEOUT", "120")),
        "assigned": float(os.getenv("PICKUP_TIMEOUT", "1800")),
        "refunding": float(os.getenv("REFUND_RESEND", "300")),
    }
