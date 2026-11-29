"""Create and inspect the local Kafka topic."""

from __future__ import annotations

import argparse

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from config.settings import BOOTSTRAP_SERVERS, PARTITIONS, REPLICATION_FACTOR, TOPIC


def ensure_topic(
    bootstrap_servers: str = BOOTSTRAP_SERVERS,
    topic: str = TOPIC,
    partitions: int = PARTITIONS,
) -> int:
    if partitions < 1:
        raise ValueError("partitions must be greater than zero")
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    metadata = admin.list_topics(timeout=10)
    if topic not in metadata.topics:
        futures = admin.create_topics(
            [NewTopic(topic, num_partitions=partitions, replication_factor=REPLICATION_FACTOR)]
        )
        try:
            futures[topic].result()
        except KafkaException as error:
            if getattr(error, "code", lambda: None)() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise RuntimeError(f"Could not create Kafka topic {topic!r}: {error}") from error

    topic_info = admin.list_topics(topic=topic, timeout=10).topics.get(topic)
    if topic_info is None or topic_info.error is not None:
        raise RuntimeError(f"Kafka topic {topic!r} could not be verified")
    actual_partitions = len(topic_info.partitions)
    replication_factors = sorted(
        {len(partition.replicas) for partition in topic_info.partitions.values()}
    )
    print(
        f"Topic {topic}: {actual_partitions} partition(s), "
        f"replication factor(s) {replication_factors}"
    )
    return actual_partitions


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default=BOOTSTRAP_SERVERS)
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument("--partitions", type=int, default=PARTITIONS)
    return parser


def main() -> None:
    args = build_parser().parse_args()
    ensure_topic(args.bootstrap_servers, args.topic, args.partitions)


if __name__ == "__main__":
    main()
