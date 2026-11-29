"""Chronological, reproducible PaySim transaction replay."""

from __future__ import annotations

import argparse
import csv
import heapq
import json
import math
import re
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path
from typing import Any, Iterator

from config.settings import DEFAULT_DATASET
from simulator.event_schema import TRANSACTION_TYPES, create_event


REQUIRED_COLUMNS = {
    "step",
    "type",
    "amount",
    "oldbalanceOrg",
    "oldbalanceDest",
}
TRANSACTION_ID_PREFIX_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


def _positive_float(value: str) -> float:
    parsed = float(value)
    if not math.isfinite(parsed) or parsed <= 0:
        raise argparse.ArgumentTypeError("must be a finite number greater than zero")
    return parsed


def _positive_int(value: str) -> int:
    parsed = int(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return parsed


def _parse_row(
    row: dict[str, str],
    row_number: int,
    *,
    include_archival: bool,
    include_evaluation_label: bool,
    transaction_id_prefix: str = "paysim",
) -> dict[str, Any]:
    try:
        step = int(row["step"])
        if step < 1:
            raise ValueError("step must be positive")
        transaction_type = row["type"]
        amount = float(row["amount"])
        old_balance_orig = float(row["oldbalanceOrg"])
        old_balance_dest = float(row["oldbalanceDest"])

        kwargs: dict[str, Any] = {}
        if include_archival:
            if "newbalanceOrig" in row:
                kwargs["new_balance_orig"] = float(row["newbalanceOrig"])
            if "newbalanceDest" in row:
                kwargs["new_balance_dest"] = float(row["newbalanceDest"])
        if include_evaluation_label:
            if "isFraud" not in row:
                raise ValueError("CSV has no isFraud column")
            kwargs["is_fraud"] = int(row["isFraud"])

        return create_event(
            transaction_id=f"{transaction_id_prefix}-{row_number:07d}",
            step=step,
            transaction_type=transaction_type,
            amount=amount,
            old_balance_orig=old_balance_orig,
            old_balance_dest=old_balance_dest,
            **kwargs,
        )
    except (KeyError, TypeError, ValueError) as error:
        raise ValueError(f"invalid PaySim record {row_number}: {error}") from error


def _inspect_csv(
    dataset: Path,
    *,
    include_archival: bool,
    include_evaluation_label: bool,
    transaction_id_prefix: str = "paysim",
) -> tuple[bool, int]:
    ordered = True
    previous_step = 0
    count = 0

    with dataset.open("r", newline="", encoding="utf-8-sig") as source:
        reader = csv.DictReader(source)
        if reader.fieldnames is None:
            raise ValueError(f"{dataset} is empty or has no CSV header")
        missing = REQUIRED_COLUMNS - set(reader.fieldnames)
        if missing:
            raise ValueError(f"PaySim CSV missing required columns: {', '.join(sorted(missing))}")
        if include_evaluation_label and "isFraud" not in reader.fieldnames:
            raise ValueError("PaySim CSV has no isFraud column for evaluation labels")

        for row_number, row in enumerate(reader, start=1):
            event = _parse_row(
                row,
                row_number,
                include_archival=include_archival,
                include_evaluation_label=include_evaluation_label,
                transaction_id_prefix=transaction_id_prefix,
            )
            step = event["prediction"]["step"]
            if step < previous_step:
                ordered = False
            previous_step = step
            count += 1

    if count == 0:
        raise ValueError(f"{dataset} contains no transactions")
    return ordered, count


def _iter_source_events(
    dataset: Path,
    *,
    include_archival: bool,
    include_evaluation_label: bool,
    transaction_id_prefix: str = "paysim",
) -> Iterator[tuple[int, dict[str, Any]]]:
    with dataset.open("r", newline="", encoding="utf-8-sig") as source:
        reader = csv.DictReader(source)
        for row_number, row in enumerate(reader, start=1):
            yield row_number, _parse_row(
                row,
                row_number,
                include_archival=include_archival,
                include_evaluation_label=include_evaluation_label,
                transaction_id_prefix=transaction_id_prefix,
            )


def _iter_external_sorted(
    dataset: Path,
    *,
    include_archival: bool,
    include_evaluation_label: bool,
    transaction_id_prefix: str = "paysim",
    chunk_size: int,
) -> Iterator[dict[str, Any]]:
    with tempfile.TemporaryDirectory(prefix="paysim-sort-") as temp_dir:
        run_paths: list[Path] = []
        chunk: list[tuple[int, int, dict[str, Any]]] = []
        for row_number, event in _iter_source_events(
            dataset,
            include_archival=include_archival,
            include_evaluation_label=include_evaluation_label,
            transaction_id_prefix=transaction_id_prefix,
        ):
            chunk.append((event["prediction"]["step"], row_number, event))
            if len(chunk) >= chunk_size:
                run_paths.append(_write_sorted_run(Path(temp_dir), chunk, len(run_paths)))
                chunk = []
        if chunk:
            run_paths.append(_write_sorted_run(Path(temp_dir), chunk, len(run_paths)))

        with ExitStack() as stack:
            runs = [stack.enter_context(path.open("r", encoding="utf-8")) for path in run_paths]

            def read_from_open_file(source: Any) -> Iterator[tuple[int, int, dict[str, Any]]]:
                for line in source:
                    step, row_number, event = json.loads(line)
                    yield step, row_number, event

            for _, _, event in heapq.merge(
                *(read_from_open_file(source) for source in runs),
                key=lambda item: (item[0], item[1]),
            ):
                yield event


def _write_sorted_run(
    temp_dir: Path,
    chunk: list[tuple[int, int, dict[str, Any]]],
    run_number: int,
) -> Path:
    chunk.sort(key=lambda item: (item[0], item[1]))
    path = temp_dir / f"run-{run_number:05d}.jsonl"
    with path.open("w", encoding="utf-8", newline="\n") as output:
        for step, row_number, event in chunk:
            output.write(json.dumps([step, row_number, event], separators=(",", ":")) + "\n")
    return path


def iter_events(
    dataset: Path,
    *,
    start_step: int = 1,
    transaction_types: set[str] | None = None,
    max_transactions: int | None = None,
    include_archival: bool = False,
    include_evaluation_label: bool = False,
    transaction_id_prefix: str = "paysim",
    sort_chunk_size: int = 100_000,
) -> Iterator[dict[str, Any]]:
    """Preflight a CSV, then stream it in stable chronological order."""
    dataset = Path(dataset)
    if start_step < 1:
        raise ValueError("start_step must be a positive integer")
    if max_transactions is not None and max_transactions <= 0:
        raise ValueError("max_transactions must be greater than zero")
    if sort_chunk_size <= 0:
        raise ValueError("sort_chunk_size must be greater than zero")
    if not TRANSACTION_ID_PREFIX_PATTERN.fullmatch(transaction_id_prefix):
        raise ValueError(
            "transaction_id_prefix must start with a letter or digit and contain "
            "only letters, digits, dot, underscore, or hyphen"
        )
    if transaction_types and not transaction_types.issubset(TRANSACTION_TYPES):
        raise ValueError(f"unsupported transaction types: {sorted(transaction_types - TRANSACTION_TYPES)}")

    ordered, _ = _inspect_csv(
        dataset,
        include_archival=include_archival,
        include_evaluation_label=include_evaluation_label,
        transaction_id_prefix=transaction_id_prefix,
    )
    source: Iterator[dict[str, Any]]
    if ordered:
        source = (
            event
            for _, event in _iter_source_events(
                dataset,
                include_archival=include_archival,
                include_evaluation_label=include_evaluation_label,
                transaction_id_prefix=transaction_id_prefix,
            )
        )
    else:
        source = _iter_external_sorted(
            dataset,
            include_archival=include_archival,
            include_evaluation_label=include_evaluation_label,
            transaction_id_prefix=transaction_id_prefix,
            chunk_size=sort_chunk_size,
        )

    def selected_events() -> Iterator[dict[str, Any]]:
        emitted = 0
        for event in source:
            prediction = event["prediction"]
            if prediction["step"] < start_step:
                continue
            if transaction_types and prediction["type"] not in transaction_types:
                continue
            yield event
            emitted += 1
            if max_transactions is not None and emitted >= max_transactions:
                break

    return selected_events()


class RateLimiter:
    """Pace publishing without accumulating a burst after a slow send."""

    def __init__(
        self,
        transactions_per_second: float,
        replay_speed: float = 1.0,
        *,
        clock: Any = time.perf_counter,
        sleeper: Any = time.sleep,
    ) -> None:
        if transactions_per_second <= 0 or replay_speed <= 0:
            raise ValueError("transaction rate and replay speed must be greater than zero")
        self._interval = 1.0 / (transactions_per_second * replay_speed)
        self._clock = clock
        self._sleeper = sleeper
        self._next_deadline: float | None = None

    def wait(self) -> None:
        now = self._clock()
        if self._next_deadline is None:
            self._next_deadline = now
        delay = self._next_deadline - now
        if delay > 0:
            self._sleeper(delay)
            now = self._clock()
        self._next_deadline = max(self._next_deadline + self._interval, now)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset", type=Path, default=DEFAULT_DATASET, help="Path to the PaySim CSV file")
    parser.add_argument("--transactions-per-second", type=_positive_float, default=100.0)
    parser.add_argument("--max-transactions", type=_positive_int)
    parser.add_argument("--start-step", type=_positive_int, default=1)
    parser.add_argument("--types", help="Comma-separated transaction types to replay")
    parser.add_argument("--replay-speed", type=_positive_float, default=1.0)
    parser.add_argument("--include-archival", action="store_true")
    parser.add_argument(
        "--include-evaluation-label",
        action="store_true",
        help="Add isFraud under evaluation only; never use this mode for model scoring",
    )
    parser.add_argument("--sort-chunk-size", type=_positive_int, default=100_000)
    parser.add_argument(
        "--transaction-id-prefix",
        default="paysim",
        help="Stable prefix for deterministic source-row transaction IDs",
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()
    from kafka.producer import publish_events

    transaction_types = None
    if args.types:
        transaction_types = {item.strip().upper() for item in args.types.split(",") if item.strip()}
        invalid = transaction_types - TRANSACTION_TYPES
        if invalid:
            raise SystemExit(f"Unsupported transaction types: {', '.join(sorted(invalid))}")

    summary = publish_events(
        lambda: iter_events(
            args.dataset,
            start_step=args.start_step,
            transaction_types=transaction_types,
            max_transactions=args.max_transactions,
            include_archival=args.include_archival,
            include_evaluation_label=args.include_evaluation_label,
            transaction_id_prefix=args.transaction_id_prefix,
            sort_chunk_size=args.sort_chunk_size,
        ),
        transactions_per_second=args.transactions_per_second,
        replay_speed=args.replay_speed,
    )
    if summary.failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
