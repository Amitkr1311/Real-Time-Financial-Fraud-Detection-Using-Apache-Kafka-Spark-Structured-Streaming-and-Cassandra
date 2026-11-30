"""KPI calculations over bounded Cassandra dashboard query results."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence


def calculate_kpis(rows: Sequence[Mapping]) -> dict[str, int | float | None]:
    total = len(rows)
    fraud = sum(row.get("predicted_class") == 1 for row in rows)
    normal = sum(row.get("predicted_class") == 0 for row in rows)
    high_risk = sum(row.get("risk_category") == "high" for row in rows)
    probabilities = []
    for row in rows:
        value = row.get("fraud_probability")
        if isinstance(value, (int, float)) and math.isfinite(value):
            probabilities.append(float(value))
    return {
        "total": total,
        "predicted_fraud": fraud,
        "predicted_normal": normal,
        "fraud_percentage": (fraud / total * 100) if total else 0.0,
        "average_probability": (
            sum(probabilities) / len(probabilities) if probabilities else None
        ),
        "high_risk": high_risk,
    }
