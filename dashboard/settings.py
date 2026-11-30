"""Environment-backed settings for the Streamlit dashboard."""

from __future__ import annotations

import math
import os
import re
from dataclasses import dataclass


_CQL_IDENTIFIER = re.compile(r"^[A-Za-z][A-Za-z0-9_]*$")


def _identifier(name: str, value: str) -> str:
    if not _CQL_IDENTIFIER.fullmatch(value):
        raise ValueError(f"{name} must be a simple CQL identifier")
    return value


@dataclass(frozen=True)
class DashboardSettings:
    host: str = "localhost"
    port: int = 9042
    keyspace: str = "fraud_detection"
    predictions_table: str = "dashboard_predictions_by_hour"
    alerts_table: str = "fraud_alerts_by_hour"
    lookup_table: str = "fraud_predictions"
    request_timeout_seconds: float = 10.0
    username: str | None = None
    password: str | None = None
    refresh_seconds: int = 5

    @classmethod
    def from_env(cls) -> "DashboardSettings":
        settings = cls(
            host=os.getenv("CASSANDRA_HOST", "localhost"),
            port=int(os.getenv("CASSANDRA_PORT", "9042")),
            keyspace=os.getenv("CASSANDRA_KEYSPACE", "fraud_detection"),
            predictions_table=os.getenv(
                "CASSANDRA_DASHBOARD_TABLE",
                "dashboard_predictions_by_hour",
            ),
            alerts_table=os.getenv(
                "CASSANDRA_ALERTS_TABLE",
                "fraud_alerts_by_hour",
            ),
            lookup_table=os.getenv("CASSANDRA_TABLE", "fraud_predictions"),
            request_timeout_seconds=float(
                os.getenv("CASSANDRA_REQUEST_TIMEOUT_SECONDS", "10")
            ),
            username=os.getenv("CASSANDRA_USERNAME") or None,
            password=os.getenv("CASSANDRA_PASSWORD") or None,
            refresh_seconds=int(os.getenv("DASHBOARD_REFRESH_SECONDS", "5")),
        )
        if not settings.host.strip():
            raise ValueError("CASSANDRA_HOST must not be empty")
        if not 1 <= settings.port <= 65535:
            raise ValueError("CASSANDRA_PORT must be between 1 and 65535")
        if (
            not math.isfinite(settings.request_timeout_seconds)
            or settings.request_timeout_seconds <= 0
        ):
            raise ValueError("CASSANDRA_REQUEST_TIMEOUT_SECONDS must be positive")
        if settings.refresh_seconds < 1:
            raise ValueError("DASHBOARD_REFRESH_SECONDS must be at least one")
        if (settings.username is None) != (settings.password is None):
            raise ValueError(
                "Set both CASSANDRA_USERNAME and CASSANDRA_PASSWORD when authentication is enabled"
            )
        _identifier("CASSANDRA_KEYSPACE", settings.keyspace)
        _identifier("CASSANDRA_DASHBOARD_TABLE", settings.predictions_table)
        _identifier("CASSANDRA_ALERTS_TABLE", settings.alerts_table)
        _identifier("CASSANDRA_TABLE", settings.lookup_table)
        return settings
