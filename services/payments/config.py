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
        "group.id": "payments-service",
        "auto.offset.reset": "earliest",
        "enable.auto.offset.store": False,
    }


def get_database_url():
    return os.getenv(
        "PAYMENTS_DATABASE_URL",
        "postgresql://payments:payments@localhost:5433/payments",
    )


def get_workers():
    return int(os.getenv("PAYMENT_WORKERS", "32"))
