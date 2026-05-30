"""
Kafka producer generating realistic order events.

Simulates e-commerce order data and publishes JSON messages
to the ``order_created`` Kafka topic at a variable rate.
"""

import json
import logging
import os
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.error import KafkaException

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)

CATEGORIES = ["Electronics", "Clothing", "Books", "Home", "Sports"]
REGIONS = ["North America", "Europe", "Asia", "South America", "Africa"]

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")


def _delivery_report(err, msg):
    """Callback invoked once per delivered (or failed) message."""
    if err is not None:
        logger.error("Delivery failed for %s: %s", msg.key(), err)
    else:
        logger.debug(
            "Delivered to %s [%d] @ offset %d",
            msg.topic(),
            msg.partition(),
            msg.offset(),
        )


def _build_order() -> dict:
    """Generate a single randomised order payload."""
    return {
        "order_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "customer_id": f"cust_{random.randint(1000, 9999)}",
        "amount": round(random.uniform(10.0, 500.0), 2),
        "category": random.choice(CATEGORIES),
        "region": random.choice(REGIONS),
        "status": "completed",
    }


def main():
    """Run the producer loop, publishing orders to Kafka."""
    producer = Producer(
        {
            "bootstrap.servers": KAFKA_BROKER,
            "client.id": "order-producer-v1",
            "enable.idempotence": True,
            "acks": "all",
            "retries": 2147483647,
            "linger.ms": 100,
        }
    )

    logger.info("Producer started – broker=%s", KAFKA_BROKER)
    order_count = 0

    while True:
        try:
            order = _build_order()
            producer.produce(
                topic="order_created",
                key=order["order_id"],
                value=json.dumps(order).encode("utf-8"),
                callback=_delivery_report,
            )
            producer.poll(0)

            order_count += 1
            if order_count % 100 == 0:
                logger.info("Produced %d orders so far", order_count)

            time.sleep(random.uniform(0.5, 2.0))

        except KafkaException as exc:
            logger.error("Kafka error: %s", exc)
            time.sleep(5)
        except Exception:
            logger.exception("Unexpected producer error")
            time.sleep(5)
        finally:
            producer.flush(timeout=1)


if __name__ == "__main__":
    main()
