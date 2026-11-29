import json
from types import SimpleNamespace

import pytest

from kafka.producer import publish_events
from simulator.event_schema import create_event


class FakeMessage:
    def __init__(self, key):
        self._key = key

    def key(self):
        return self._key


class FakeProducer:
    def __init__(self, delivery_error=None, topic_available=True):
        self.records = []
        self.callbacks = []
        self.flush_called = False
        self.delivery_error = delivery_error
        self.topic_available = topic_available

    def list_topics(self, topic, timeout):
        assert timeout == 10
        topics = {topic: SimpleNamespace(error=None)} if self.topic_available else {}
        return SimpleNamespace(topics=topics)

    def produce(self, topic, *, key, value, callback):
        self.records.append((topic, key, value))
        self.callbacks.append((callback, key))

    def poll(self, _timeout):
        assert _timeout >= 0
        if self.callbacks:
            callback, key = self.callbacks.pop(0)
            callback(self.delivery_error, FakeMessage(key))

    def flush(self, _timeout):
        assert _timeout >= 0
        self.flush_called = True
        while self.callbacks:
            self.poll(0)
        return 0


def test_publisher_reports_delivery_ack_and_serializes_with_transaction_key(capsys):
    producer = FakeProducer()
    events = [
        create_event(f"sample-{index}", index + 1, "PAYMENT", 1.0, 10.0, 20.0)
        for index in range(2)
    ]

    summary = publish_events(
        events,
        transactions_per_second=100_000,
        producer=producer,
    )

    assert summary.attempted == 2
    assert summary.acknowledged == 2
    assert summary.failed == 0
    assert producer.flush_called
    assert [record[1] for record in producer.records] == [b"sample-0", b"sample-1"]
    assert [json.loads(record[2])["transaction_id"] for record in producer.records] == [
        "sample-0",
        "sample-1",
    ]
    assert '"acknowledged": 2' in capsys.readouterr().out


def test_publisher_reports_delivery_failures(capsys):
    producer = FakeProducer(delivery_error=RuntimeError("test delivery failure"))
    event = create_event("sample-failed", 1, "PAYMENT", 1.0, 10.0, 20.0)

    summary = publish_events([event], transactions_per_second=100_000, producer=producer)

    assert summary.attempted == 1
    assert summary.acknowledged == 0
    assert summary.failed == 1
    assert "sample-failed" in capsys.readouterr().err


def test_publisher_surfaces_missing_topic():
    producer = FakeProducer(topic_available=False)
    event = create_event("sample", 1, "PAYMENT", 1.0, 10.0, 20.0)

    with pytest.raises(RuntimeError, match="topic"):
        publish_events([event], producer=producer)

    assert producer.flush_called


def test_rate_limiter_supports_configured_target_rates():
    from simulator.transaction_simulator import RateLimiter

    for rate in (100, 500, 1000):
        now = [0.0]
        delays = []

        def sleep(delay):
            delays.append(delay)
            now[0] += delay

        limiter = RateLimiter(rate, clock=lambda: now[0], sleeper=sleep)
        limiter.wait()
        limiter.wait()

        assert delays == pytest.approx([1 / rate])
