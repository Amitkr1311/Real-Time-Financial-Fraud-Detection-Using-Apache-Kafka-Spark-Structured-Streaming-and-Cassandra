import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xgboost as xgb

from spark.inference import (
    classify_probability,
    load_booster,
    load_inference_contract,
    score_partition,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]
MODEL_PATH = PROJECT_ROOT / "xgboost_fraud_model.json"
METADATA_PATH = PROJECT_ROOT / "model_metadata.json"
METADATA = json.loads(METADATA_PATH.read_text(encoding="utf-8"))
FEATURE_ORDER = tuple(METADATA["feature_order"])
FEATURE_COLUMNS = tuple(f"model_feature_{index}" for index in range(len(FEATURE_ORDER)))


def _raw_transaction(transaction_id="tx-1", transaction_type="CASH_OUT"):
    return {
        "transaction_id": transaction_id,
        "step": 1,
        "type": transaction_type,
        "amount": 229133.94,
        "oldBalanceOrig": 15325.0,
        "oldBalanceDest": 5083.0,
    }


def _worker_row(transaction, **extra_fields):
    normalized_type = str(transaction["type"]).strip().upper()
    numeric_features = METADATA["numeric_feature_order"]
    feature_values = [
        np.float32(transaction[name])
        for name in numeric_features
    ]
    ordered_categories = sorted(
        METADATA["categorical_mapping"].items(),
        key=lambda item: item[1]["one_hot_index"],
    )
    feature_values.extend(
        np.float32(normalized_type == category)
        for category, _ in ordered_categories
    )
    row = {
        "transaction_id": transaction["transaction_id"],
        "step": transaction["step"],
        "type": transaction["type"],
        "amount": transaction["amount"],
        **{
            name: value
            for name, value in zip(FEATURE_COLUMNS, feature_values)
        },
        **extra_fields,
    }
    return row


def _score(rows, contract=None, *, batch_size=256):
    inference_contract = contract or load_inference_contract(
        MODEL_PATH,
        METADATA,
        FEATURE_ORDER,
    )
    return list(
        score_partition(
            rows,
            model_path=inference_contract.model_path,
            feature_columns=FEATURE_COLUMNS,
            feature_order=inference_contract.feature_order,
            decision_threshold=inference_contract.decision_threshold,
            best_iteration=inference_contract.best_iteration,
            high_risk_category=inference_contract.high_risk_category,
            low_risk_category=inference_contract.low_risk_category,
            batch_size=batch_size,
        )
    )


def test_saved_model_and_metadata_feature_contract_match():
    contract = load_inference_contract(MODEL_PATH, METADATA, FEATURE_ORDER)
    booster = load_booster(contract.model_path, contract.feature_order)

    assert tuple(booster.feature_names) == FEATURE_ORDER
    assert contract.best_iteration == METADATA["training"]["best_iteration"]
    assert contract.decision_threshold == METADATA["decision_threshold"]
    assert booster.num_features() == 9


def test_probability_matches_standalone_xgb_classifier():
    transaction = _raw_transaction()
    row = _worker_row(transaction)
    scored = _score([row])[0]

    features = np.asarray(
        [[row[name] for name in FEATURE_COLUMNS]],
        dtype=np.float32,
    )
    standalone_input = pd.DataFrame(features, columns=FEATURE_ORDER)
    classifier = xgb.XGBClassifier()
    classifier.load_model(str(MODEL_PATH))
    expected_probability = float(classifier.predict_proba(standalone_input)[0, 1])

    assert scored[0] == transaction["transaction_id"]
    assert scored[4] == pytest.approx(expected_probability, rel=0, abs=1e-7)
    assert scored[5] == int(expected_probability >= METADATA["decision_threshold"])
    assert scored[6] in {"high", "low"}
    assert scored[7] == METADATA["decision_threshold"]
    assert scored[8] is not None
    assert scored[9] >= 0


def test_multiple_and_unknown_categories_are_scored_without_crashing():
    transactions = [
        _raw_transaction("known-1", "CASH_OUT"),
        _raw_transaction("known-2", "PAYMENT"),
        _raw_transaction("unknown", "UNSEEN_TEST_TYPE"),
    ]
    rows = [_worker_row(transaction) for transaction in transactions]
    scored = _score(rows, batch_size=2)

    assert [row[0] for row in scored] == [transaction["transaction_id"] for transaction in transactions]
    assert all(0.0 <= row[4] <= 1.0 for row in scored)
    assert all(row[6] in {"high", "low"} for row in scored)
    unknown_features = [rows[2][name] for name in FEATURE_COLUMNS[4:]]
    assert unknown_features == [0.0] * 5


def test_actual_label_and_archival_values_do_not_change_inference():
    transaction = _raw_transaction()
    first = _worker_row(
        transaction,
        isFraud=0,
        newBalanceOrig=0.0,
        newBalanceDest=234216.94,
    )
    second = _worker_row(
        transaction,
        isFraud=1,
        newBalanceOrig=999999.0,
        newBalanceDest=1.0,
    )

    assert _score([first])[0][4] == _score([second])[0][4]


def test_model_is_cached_across_records_and_uses_saved_threshold():
    load_booster.cache_clear()
    rows = [_worker_row(_raw_transaction(f"tx-{index}")) for index in range(3)]
    scored = _score(rows, batch_size=1)

    assert len(scored) == 3
    assert load_booster.cache_info().misses == 1
    assert load_booster.cache_info().hits >= 2
    threshold = METADATA["decision_threshold"]
    assert classify_probability(threshold, threshold) == 1
    assert classify_probability(np.nextafter(threshold, 0.0), threshold) == 0


def test_missing_model_file_fails_explicitly(tmp_path):
    with pytest.raises(FileNotFoundError, match="model file"):
        load_inference_contract(
            tmp_path / "missing.json",
            METADATA,
            FEATURE_ORDER,
        )


def test_empty_partition_does_not_load_or_fail_model():
    load_booster.cache_clear()

    assert list(
        score_partition(
            [],
            model_path="missing-model.json",
            feature_columns=FEATURE_COLUMNS,
            feature_order=FEATURE_ORDER,
            decision_threshold=METADATA["decision_threshold"],
            best_iteration=METADATA["training"]["best_iteration"],
        )
    ) == []
    assert load_booster.cache_info().misses == 0
