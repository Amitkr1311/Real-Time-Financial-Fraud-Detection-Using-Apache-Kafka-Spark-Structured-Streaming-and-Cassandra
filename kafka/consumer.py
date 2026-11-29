"""Consume and validate financial transaction events for ingestion verification."""

from __future__ import annotations

import argparse
import json
import time
import uuid
from typing import Any

from confluent_kafka import Consumer, KafkaError

from config.settings import BOOTSTRAP_SERVERS, TOPIC
from simulator.event_schema import validate_event


def consume_events(
    *,
    bootstrap_servers: str = BOOTSTRAP_SERVERS,
    topic: str = TOPIC,
    group_id: str = "financial-transactions-verifier",
    offset_reset: str = "earliest",
    max_messages: int = 10,
    timeout_seconds: float = 10.0,
    consumer: Any | None = None,
) -> dict[str, int]:
    if offset_reset not in {"earliest", "latest"}:
        raise ValueError("offset_reset must be earliest or latest")
    if max_messages <= 0 or timeout_seconds <= 0:
        raise ValueError("message limit and timeout must be greater than zero")

    client = consumer or Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": offset_reset,
            "enable.auto.commit": False,
        }
    )
    client.subscribe([topic])
    counts = {"consumed": 0, "invalid": 0}
    try:
        deadline = time.monotonic() + timeout_seconds
        while counts["consumed"] < max_messages and time.monotonic() < deadline:
            message = client.poll(min(1.0, max(0.0, deadline - time.monotonic())))
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(f"Kafka consumer error: {message.error()}")
            try:
                event = validate_event(json.loads(message.value().decode("utf-8")))
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as error:
                counts["invalid"] += 1
                print(f"Invalid record at {message.topic()}[{message.partition()}]@{message.offset()}: {error}")
                continue

            prediction = event["prediction"]
            print(
                json.dumps(
                    {
                        "transaction_id": event["transaction_id"],
                        **prediction,
                    },
                    separators=(",", ":"),
                )
            )
            counts["consumed"] += 1
        if counts["consumed"]:
            client.commit(asynchronous=False)
    finally:
        client.close()
    print(json.dumps(counts, indent=2))
    return counts


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default=BOOTSTRAP_SERVERS)
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument("--group-id", default=f"financial-transactions-{uuid.uuid4().hex[:8]}")
    parser.add_argument("--offset", choices=("earliest", "latest"), default="earliest")
    parser.add_argument("--max-messages", type=int, default=10)
    parser.add_argument("--timeout-seconds", type=float, default=10.0)
    return parser


def main() -> None:
    args = build_parser().parse_args()
    if args.max_messages <= 0 or args.timeout_seconds <= 0:
        raise SystemExit("--max-messages and --timeout-seconds must be greater than zero")
    counts = consume_events(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        group_id=args.group_id,
        offset_reset=args.offset,
        max_messages=args.max_messages,
        timeout_seconds=args.timeout_seconds,
    )
    if counts["invalid"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
