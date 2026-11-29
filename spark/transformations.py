"""Model B feature-contract loading and Spark one-hot transformation."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


@dataclass(frozen=True)
class FeatureContract:
    required_raw_features: tuple[str, ...]
    numeric_feature_order: tuple[str, ...]
    categorical_feature: str
    category_to_feature: tuple[tuple[str, str], ...]
    feature_order: tuple[str, ...]
    unknown_category_behavior: str


def load_feature_contract(metadata_path: Path) -> FeatureContract:
    """Load and verify the feature names/order rather than re-inventing them."""
    with Path(metadata_path).open("r", encoding="utf-8") as source:
        metadata: dict[str, Any] = json.load(source)

    required_raw = tuple(metadata["required_raw_features"])
    numeric_order = tuple(metadata["numeric_feature_order"])
    feature_order = tuple(metadata["feature_order"])
    feature_names = tuple(metadata["feature_names"])
    categorical_feature = metadata["categorical_feature"]
    mapping = metadata["categorical_mapping"]

    if feature_names != feature_order:
        raise ValueError("model_metadata feature_names and feature_order disagree")
    if set(required_raw) != set(numeric_order) | {categorical_feature}:
        raise ValueError("model_metadata raw features do not match its numeric/category fields")

    ordered_mapping = sorted(
        mapping.items(),
        key=lambda item: item[1]["one_hot_index"],
    )
    indexes = [entry["one_hot_index"] for _, entry in ordered_mapping]
    if indexes != list(range(len(indexes))):
        raise ValueError("categorical one-hot indexes must be contiguous and start at zero")

    category_to_feature = tuple(
        (category, entry["feature_name"])
        for category, entry in ordered_mapping
    )
    expected_order = numeric_order + tuple(
        feature_name for _, feature_name in category_to_feature
    )
    if feature_order != expected_order:
        raise ValueError("feature_order does not match numeric and categorical metadata")

    behavior = metadata["unknown_category_behavior"]
    if behavior != "All-zero one-hot vector":
        raise ValueError(f"unsupported unknown-category behavior: {behavior!r}")

    return FeatureContract(
        required_raw_features=required_raw,
        numeric_feature_order=numeric_order,
        categorical_feature=categorical_feature,
        category_to_feature=category_to_feature,
        feature_order=feature_order,
        unknown_category_behavior=behavior,
    )


def _feature_expressions(contract: FeatureContract) -> list[Column]:
    expressions = [
        F.col(feature).alias(feature)
        for feature in contract.numeric_feature_order
    ]
    category_column = F.col(contract.categorical_feature)
    expressions.extend(
        F.when(category_column == category, F.lit(1))
        .otherwise(F.lit(0))
        .alias(feature_name)
        for category, feature_name in contract.category_to_feature
    )
    return expressions


def engineer_features(rows: DataFrame, contract: FeatureContract) -> DataFrame:
    """Return only model feature columns, in the exact metadata-defined order."""
    return rows.select(*_feature_expressions(contract))


def prepare_inference_rows(rows: DataFrame, contract: FeatureContract) -> DataFrame:
    """Keep display context separate from the metadata-ordered model inputs."""
    feature_columns = [
        expression.alias(f"model_feature_{index}")
        for index, expression in enumerate(_feature_expressions(contract))
    ]
    return rows.select(
        "transaction_id",
        "step",
        "type",
        "amount",
        *feature_columns,
    )
