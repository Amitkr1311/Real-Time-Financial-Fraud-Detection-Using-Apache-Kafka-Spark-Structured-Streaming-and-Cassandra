"""Publish validated PaySim events to Kafka with pacing and delivery reports."""

from __future__ import annotations

import json
import sys
import time
from dataclasses import asdict, dataclass
from typing import Any, Callable, Iterable

from confluent_kafka import KafkaException, Producer

from config.settings import BOOTSTRAP_SERVERS, TOPIC
from simulator.event_schema import validate_event
from simulator.transaction_simulator import RateLimiter


@dataclass
class PublishSummary:
    attempted: int = 0
    acknowledged: int = 0
    failed: int = 0
    pending: int = 0
    duration_seconds: float = 0.0
    configured_transactions_per_second: float = 0.0
    replay_speed: float = 1.0

    def as_report(self) -> dict[str, Any]:
        actual_rate = self.acknowledged / self.duration_seconds if self.duration_seconds else 0.0
        return {
            **asdict(self),
            "actual_transactions_per_second": round(actual_rate, 3),
        }


def _producer_config(bootstrap_servers: str) -> dict[str, Any]:
    return {
        "bootstrap.servers": bootstrap_servers,
        "client.id": "paysim-transaction-simulator",
        "acks": "all",
        "enable.idempotence": True,
        "retries": 10,
        "message.timeout.ms": 30000,
    }


def publish_events(
    events: Iterable[dict[str, Any]] | Callable[[], Iterable[dict[str, Any]]],
    *,
    transactions_per_second: float = 100.0,
    replay_speed: float = 1.0,
    bootstrap_servers: str = BOOTSTRAP_SERVERS,
    topic: str = TOPIC,
    producer: Any | None = None,
) -> PublishSummary:
    if transactions_per_second <= 0 or replay_speed <= 0:
        raise ValueError("transaction rate and replay speed must be greater than zero")

    client = producer if producer is not None else Producer(_producer_config(bootstrap_servers))
    summary = PublishSummary(
        configured_transactions_per_second=transactions_per_second,
        replay_speed=replay_speed,
    )
    started: float | None = None
    limiter = RateLimiter(transactions_per_second, replay_speed)

    def on_delivery(error: Any, message: Any) -> None:
        if error is not None:
            summary.failed += 1
            print(
                f"Delivery failed for {message.key().decode('utf-8')}: {error}",
                file=sys.stderr,
            )
        else:
            summary.acknowledged += 1

    try:
        metadata = client.list_topics(topic, timeout=10)
        topic_metadata = metadata.topics.get(topic)
        if topic_metadata is None or topic_metadata.error is not None:
            raise RuntimeError(
                f"Kafka topic {topic!r} is unavailable; create it with "
                "'python -m kafka.topic_manager' before publishing"
            )

        source = events() if callable(events) else events
        started = time.perf_counter()
        for event in source:
            validate_event(event)
            transaction_id = event["transaction_id"]
            value = json.dumps(event, separators=(",", ":"), allow_nan=False).encode("utf-8")
            summary.attempted += 1
            limiter.wait()
            enqueue_started = time.perf_counter()
            while True:
                try:
                    client.produce(
                        topic,
                        key=transaction_id.encode("utf-8"),
                        value=value,
                        callback=on_delivery,
                    )
                    break
                except BufferError:
                    if time.perf_counter() - enqueue_started >= 30:
                        summary.failed += 1
                        print(f"Producer queue remained full; could not enqueue {transaction_id}", file=sys.stderr)
                        break
                    client.poll(0.1)
                except KafkaException as error:
                    summary.failed += 1
                    print(f"Could not enqueue {transaction_id}: {error}", file=sys.stderr)
                    break
            client.poll(0)
    finally:
        remaining = client.flush(30)
        summary.duration_seconds = time.perf_counter() - started if started is not None else 0.0
        if remaining:
            summary.pending = remaining
            summary.failed += remaining
            print(f"{remaining} message(s) still pending after flush timeout", file=sys.stderr)

    print(json.dumps(summary.as_report(), indent=2))
    return summary


def main() -> None:
    from simulator.transaction_simulator import main as simulator_main

    simulator_main()


if __name__ == "__main__":
    main()
