import pytest

from simulator.event_schema import create_event, prediction_payload, validate_event


def sample_event(**kwargs):
    return create_event(
        "paysim-0000001",
        1,
        "PAYMENT",
        12.5,
        100.0,
        20.0,
        **kwargs,
    )


def test_prediction_payload_isolated_from_label_and_post_transaction_balances():
    event = sample_event(
        new_balance_orig=87.5,
        new_balance_dest=32.5,
        is_fraud=1,
    )

    assert set(prediction_payload(event)) == {
        "step",
        "type",
        "amount",
        "oldBalanceOrig",
        "oldBalanceDest",
    }
    assert "isFraud" not in prediction_payload(event)
    assert "newBalanceOrig" not in prediction_payload(event)
    assert "newBalanceDest" not in prediction_payload(event)


def test_production_event_does_not_need_evaluation_or_archival_fields():
    event = sample_event()

    assert set(event) == {"transaction_id", "prediction"}
    assert validate_event(event) is event


@pytest.mark.parametrize(
    "mutation",
    [
        lambda e: e["prediction"].update(amount=float("nan")),
        lambda e: e["prediction"].update(type="UNKNOWN"),
        lambda e: e["prediction"].update(newBalanceOrig=1.0),
        lambda e: e.update(isFraud=1),
        lambda e: e.update(evaluation={"isFraud": 2}),
    ],
)
def test_invalid_or_leaking_events_are_rejected(mutation):
    event = sample_event()
    mutation(event)

    with pytest.raises(ValueError):
        validate_event(event)
