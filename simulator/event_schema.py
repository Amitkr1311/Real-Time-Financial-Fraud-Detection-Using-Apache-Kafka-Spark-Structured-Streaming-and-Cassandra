"""Event construction and validation for the PaySim streaming payload."""

from __future__ import annotations

import math
from typing import Any


TRANSACTION_TYPES = frozenset({"CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"})
PREDICTION_FIELDS = (
    "step",
    "type",
    "amount",
    "oldBalanceOrig",
    "oldBalanceDest",
)
_EVENT_FIELDS = {"transaction_id", "prediction", "archival", "evaluation"}
_ARCHIVAL_FIELDS = {"newBalanceOrig", "newBalanceDest"}


def _finite_number(value: Any, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field} must be numeric")
    try:
        number = float(value)
    except OverflowError as error:
        raise ValueError(f"{field} must be finite") from error
    if not math.isfinite(number):
        raise ValueError(f"{field} must be finite")
    return number


def create_event(
    transaction_id: str,
    step: int,
    transaction_type: str,
    amount: float,
    old_balance_orig: float,
    old_balance_dest: float,
    *,
    new_balance_orig: float | None = None,
    new_balance_dest: float | None = None,
    is_fraud: int | None = None,
) -> dict[str, Any]:
    """Create an event with model inputs isolated from optional non-model data."""
    event: dict[str, Any] = {
        "transaction_id": transaction_id,
        "prediction": {
            "step": step,
            "type": transaction_type,
            "amount": amount,
            "oldBalanceOrig": old_balance_orig,
            "oldBalanceDest": old_balance_dest,
        },
    }

    archival = {}
    if new_balance_orig is not None:
        archival["newBalanceOrig"] = new_balance_orig
    if new_balance_dest is not None:
        archival["newBalanceDest"] = new_balance_dest
    if archival:
        event["archival"] = archival

    if is_fraud is not None:
        event["evaluation"] = {"isFraud": is_fraud}

    validate_event(event)
    return event


def validate_event(event: Any) -> dict[str, Any]:
    """Validate event structure, numeric fields, and strict prediction isolation."""
    if not isinstance(event, dict):
        raise ValueError("event must be a JSON object")
    if set(event) - _EVENT_FIELDS:
        raise ValueError(f"unsupported event fields: {sorted(set(event) - _EVENT_FIELDS)}")
    if not isinstance(event.get("transaction_id"), str) or not event["transaction_id"]:
        raise ValueError("transaction_id must be a non-empty string")

    prediction = event.get("prediction")
    if not isinstance(prediction, dict) or set(prediction) != set(PREDICTION_FIELDS):
        raise ValueError(f"prediction must contain exactly: {', '.join(PREDICTION_FIELDS)}")
    step = prediction["step"]
    if isinstance(step, bool) or not isinstance(step, int) or step < 1:
        raise ValueError("prediction.step must be a positive integer")
    transaction_type = prediction["type"]
    if not isinstance(transaction_type, str) or transaction_type not in TRANSACTION_TYPES:
        raise ValueError(f"unsupported transaction type: {transaction_type!r}")
    for field in ("amount", "oldBalanceOrig", "oldBalanceDest"):
        if _finite_number(prediction[field], f"prediction.{field}") < 0:
            raise ValueError(f"prediction.{field} must not be negative")

    if "archival" in event:
        archival = event["archival"]
        if not isinstance(archival, dict) or set(archival) - _ARCHIVAL_FIELDS:
            raise ValueError("archival may contain only newBalanceOrig/newBalanceDest")
        for field, value in archival.items():
            if _finite_number(value, f"archival.{field}") < 0:
                raise ValueError(f"archival.{field} must not be negative")

    if "evaluation" in event:
        evaluation = event["evaluation"]
        if not isinstance(evaluation, dict) or set(evaluation) != {"isFraud"}:
            raise ValueError("evaluation must contain only isFraud")
        label = evaluation["isFraud"]
        if isinstance(label, bool) or not isinstance(label, int) or label not in (0, 1):
            raise ValueError("evaluation.isFraud must be 0 or 1")

    return event


def prediction_payload(event: dict[str, Any]) -> dict[str, Any]:
    """Return only the fields accepted by the single-transaction fraud model."""
    validate_event(event)
    return {field: event["prediction"][field] for field in PREDICTION_FIELDS}
