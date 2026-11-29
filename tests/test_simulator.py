import csv

import pytest

from simulator.transaction_simulator import RateLimiter, iter_events


FIELDS = [
    "step",
    "type",
    "amount",
    "nameOrig",
    "oldbalanceOrg",
    "newbalanceOrig",
    "nameDest",
    "oldbalanceDest",
    "newbalanceDest",
    "isFraud",
]


def write_dataset(path, rows):
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)


def row(step, transaction_type="PAYMENT", amount="10", label="0"):
    return {
        "step": str(step),
        "type": transaction_type,
        "amount": amount,
        "nameOrig": "ignored-customer",
        "oldbalanceOrg": "100",
        "newbalanceOrig": "90",
        "nameDest": "ignored-destination",
        "oldbalanceDest": "20",
        "newbalanceDest": "30",
        "isFraud": label,
    }


def test_sorts_by_step_stably_and_uses_source_row_ids(tmp_path):
    dataset = tmp_path / "unsorted.csv"
    write_dataset(dataset, [row(3), row(1), row(1, "TRANSFER"), row(2)])

    events = list(iter_events(dataset, sort_chunk_size=2))

    assert [event["prediction"]["step"] for event in events] == [1, 1, 2, 3]
    assert [event["transaction_id"] for event in events] == [
        "paysim-0000002",
        "paysim-0000003",
        "paysim-0000004",
        "paysim-0000001",
    ]


def test_custom_transaction_id_prefix_remains_deterministic(tmp_path):
    dataset = tmp_path / "prefixed.csv"
    write_dataset(dataset, [row(1), row(2)])

    events = list(iter_events(dataset, transaction_id_prefix="integration-run-7"))

    assert [event["transaction_id"] for event in events] == [
        "integration-run-7-0000001",
        "integration-run-7-0000002",
    ]


def test_invalid_transaction_id_prefix_is_rejected(tmp_path):
    dataset = tmp_path / "invalid-prefix.csv"
    write_dataset(dataset, [row(1)])

    with pytest.raises(ValueError, match="transaction_id_prefix"):
        list(iter_events(dataset, transaction_id_prefix="../invalid"))


def test_filters_start_step_type_and_max_count(tmp_path):
    dataset = tmp_path / "ordered.csv"
    write_dataset(dataset, [row(1), row(2, "TRANSFER"), row(3), row(4, "TRANSFER")])

    events = list(
        iter_events(
            dataset,
            start_step=2,
            transaction_types={"TRANSFER"},
            max_transactions=1,
        )
    )

    assert [event["transaction_id"] for event in events] == ["paysim-0000002"]


def test_label_and_archive_are_opt_in_and_separate(tmp_path):
    dataset = tmp_path / "labeled.csv"
    write_dataset(dataset, [row(1, label="1")])

    event = next(iter_events(dataset, include_archival=True, include_evaluation_label=True))

    assert event["evaluation"] == {"isFraud": 1}
    assert event["archival"] == {"newBalanceOrig": 90.0, "newBalanceDest": 30.0}
    assert "isFraud" not in event["prediction"]


def test_preflight_rejects_bad_record_before_yielding_any_events(tmp_path):
    dataset = tmp_path / "invalid.csv"
    write_dataset(dataset, [row(1), row(2, amount="nan")])

    with pytest.raises(ValueError, match="record 2"):
        list(iter_events(dataset))


def test_rate_limiter_applies_replay_speed_without_bursting():
    now = [0.0]
    delays = []

    def sleep(delay):
        delays.append(delay)
        now[0] += delay

    limiter = RateLimiter(
        100,
        2,
        clock=lambda: now[0],
        sleeper=sleep,
    )
    for _ in range(3):
        limiter.wait()

    assert delays == pytest.approx([0.005, 0.005])


def test_nonpositive_rate_is_rejected():
    with pytest.raises(ValueError):
        RateLimiter(0)
