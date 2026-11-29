import json
import os
import time
import uuid

import pytest

from confluent_kafka import Consumer, Producer

from config.settings import TOPIC
from simulator.event_schema import create_event, validate_event


pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_KAFKA_INTEGRATION") != "1",
    reason="set RUN_KAFKA_INTEGRATION=1 when the local Kafka broker is running",
)


def test_publish_and_consume_sample_events():
    bootstrap_servers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "enable.idempotence": True,
            "acks": "all",
        }
    )
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": f"kafka-integration-{uuid.uuid4().hex}",
            "auto.offset.reset": "latest",
            "enable.auto.commit": False,
        }
    )
    delivered = []
    events = [
        create_event(f"test-{uuid.uuid4().hex}-{index}", index + 1, "PAYMENT", 1, 10, 20)
        for index in range(3)
    ]
    try:
        metadata = producer.list_topics(TOPIC, timeout=10)
        assert TOPIC in metadata.topics
        assert len(metadata.topics[TOPIC].partitions) == 3
        consumer.subscribe([TOPIC])
        deadline = time.monotonic() + 10
        while not consumer.assignment() and time.monotonic() < deadline:
            consumer.poll(0.5)
        assert consumer.assignment()

        for event in events:
            producer.produce(
                TOPIC,
                key=event["transaction_id"],
                value=json.dumps(event),
                callback=lambda error, message: delivered.append((error, message)),
            )
        assert producer.flush(15) == 0
        assert len(delivered) == len(events)
        assert all(error is None for error, _ in delivered)

        expected_ids = {event["transaction_id"] for event in events}
        received_ids = []
        deadline = time.monotonic() + 10
        while len(received_ids) < len(events) and time.monotonic() < deadline:
            message = consumer.poll(0.5)
            if message is None:
                continue
            assert message.error() is None
            event = validate_event(json.loads(message.value().decode("utf-8")))
            if event["transaction_id"] in expected_ids:
                received_ids.append(event["transaction_id"])

        assert len(received_ids) == len(events)
        assert set(received_ids) == expected_ids
    finally:
        consumer.close()
