"""Batch XGBoost inference for Spark worker partitions."""

from __future__ import annotations

import json
import logging
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import lru_cache
from itertools import islice
from pathlib import Path
from time import perf_counter
from typing import Any, Iterable, Iterator

import numpy as np
import xgboost as xgb


LOGGER = logging.getLogger(__name__)
XGBOOST_VERSION = xgb.__version__
SUPPORTED_XGBOOST_VERSIONS = {"3.2.0", "3.4.1"}
INFERENCE_BATCH_SIZE = 256


@dataclass(frozen=True)
class InferenceContract:
    model_path: str
    feature_order: tuple[str, ...]
    decision_threshold: float
    best_iteration: int
    high_risk_category: str
    low_risk_category: str


@lru_cache(maxsize=4)
def load_booster(model_path: str, feature_order: tuple[str, ...]) -> xgb.Booster:
    """Load and validate one model per worker process and artifact contract."""
    if XGBOOST_VERSION not in SUPPORTED_XGBOOST_VERSIONS:
        raise RuntimeError(
            "XGBoost 3.2.0 (Spark runtime) or 3.4.1 (validated standalone runtime) "
            f"is required; found {XGBOOST_VERSION}"
        )

    path = Path(model_path)
    if not path.is_file():
        raise FileNotFoundError(f"XGBoost model file does not exist: {path}")

    booster = xgb.Booster()
    try:
        booster.load_model(str(path))
    except (OSError, ValueError, xgb.core.XGBoostError) as error:
        raise RuntimeError(f"Could not load XGBoost model from {path}: {error}") from error

    actual_features = tuple(booster.feature_names or ())
    if actual_features != feature_order:
        raise ValueError(
            "XGBoost model feature names/order differ from metadata: "
            f"model={actual_features}, metadata={feature_order}"
        )
    if booster.num_features() != len(feature_order):
        raise ValueError(
            f"XGBoost model expects {booster.num_features()} features; "
            f"metadata defines {len(feature_order)}"
        )

    objective = json.loads(booster.save_config())["learner"]["objective"]["name"]
    if objective != "binary:logistic":
        raise ValueError(f"Expected binary:logistic XGBoost objective, found {objective!r}")

    booster.set_param({"nthread": 1})
    return booster


def load_inference_contract(
    model_path: Path,
    metadata: dict[str, Any],
    feature_order: Iterable[str],
) -> InferenceContract:
    """Validate metadata and model before starting a streaming query."""
    ordered_features = tuple(feature_order)
    if tuple(metadata.get("feature_order", ())) != ordered_features:
        raise ValueError("Feature contract order differs from model_metadata.json")
    if tuple(metadata.get("feature_names", ())) != ordered_features:
        raise ValueError("Feature contract names differ from model_metadata.json")

    threshold = float(metadata["decision_threshold"])
    if not math.isfinite(threshold) or not 0.0 <= threshold <= 1.0:
        raise ValueError(f"Invalid decision threshold in metadata: {threshold!r}")

    risk_categories = metadata["risk_category"]
    if risk_categories.get("high") != "fraud_probability >= decision_threshold":
        raise ValueError("Unsupported high-risk definition in model metadata")
    if risk_categories.get("low") != "fraud_probability < decision_threshold":
        raise ValueError("Unsupported low-risk definition in model metadata")

    path = Path(model_path).resolve()
    booster = load_booster(str(path), ordered_features)
    saved_best_iteration = booster.attr("best_iteration")
    metadata_best_iteration = metadata.get("training", {}).get("best_iteration")
    if saved_best_iteration is None or metadata_best_iteration is None:
        raise ValueError("Model and metadata must both specify best_iteration")
    best_iteration = int(saved_best_iteration)
    if best_iteration != int(metadata_best_iteration):
        raise ValueError(
            "Model best_iteration differs from metadata: "
            f"model={best_iteration}, metadata={metadata_best_iteration}"
        )
    if best_iteration < 0 or best_iteration >= booster.num_boosted_rounds():
        raise ValueError(f"Invalid best_iteration value: {best_iteration}")

    return InferenceContract(
        model_path=str(path),
        feature_order=ordered_features,
        decision_threshold=threshold,
        best_iteration=best_iteration,
        high_risk_category="high",
        low_risk_category="low",
    )


def classify_probability(probability: float, decision_threshold: float) -> int:
    """Apply the saved binary decision threshold."""
    return int(probability >= decision_threshold)


def score_partition(
    rows: Iterable[Any],
    *,
    model_path: str,
    feature_columns: tuple[str, ...],
    feature_order: tuple[str, ...],
    decision_threshold: float,
    best_iteration: int,
    high_risk_category: str = "high",
    low_risk_category: str = "low",
    batch_size: int = INFERENCE_BATCH_SIZE,
) -> Iterator[tuple[Any, ...]]:
    """Score bounded batches, reusing a cached Booster within each worker."""
    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero")
    if len(feature_columns) != len(feature_order):
        raise ValueError("Feature columns do not match the model feature order")

    iterator = iter(rows)
    while True:
        batch = list(islice(iterator, batch_size))
        if not batch:
            return

        booster = load_booster(model_path, feature_order)
        values = np.asarray(
            [
                [record[column] for column in feature_columns]
                for record in batch
            ],
            dtype=np.float32,
        )
        started = perf_counter()
        try:
            matrix = xgb.DMatrix(values, feature_names=list(feature_order))
            probabilities = booster.predict(
                matrix,
                iteration_range=(0, best_iteration + 1),
            )
        except (ValueError, xgb.core.XGBoostError) as error:
            transaction_ids = [record["transaction_id"] for record in batch]
            LOGGER.exception(
                "XGBoost inference failed for transaction IDs %s",
                transaction_ids,
            )
            raise RuntimeError(
                f"XGBoost inference failed for transaction IDs {transaction_ids}"
            ) from error
        inference_ms_per_record = (
            (perf_counter() - started) * 1000.0 / len(batch)
        )

        if len(probabilities) != len(batch):
            raise RuntimeError(
                f"XGBoost returned {len(probabilities)} scores for {len(batch)} records"
            )
        if not np.isfinite(probabilities).all() or np.any(probabilities < 0.0) or np.any(
            probabilities > 1.0
        ):
            raise RuntimeError("XGBoost returned a non-finite or out-of-range probability")

        processing_timestamp = datetime.now(timezone.utc).replace(tzinfo=None)
        for record, probability_value in zip(batch, probabilities):
            probability = float(probability_value)
            predicted_class = classify_probability(probability, decision_threshold)
            risk_category = (
                high_risk_category if predicted_class else low_risk_category
            )
            yield (
                record["transaction_id"],
                int(record["step"]),
                str(record["type"]),
                float(record["amount"]),
                probability,
                predicted_class,
                risk_category,
                decision_threshold,
                processing_timestamp,
                inference_ms_per_record,
            )
