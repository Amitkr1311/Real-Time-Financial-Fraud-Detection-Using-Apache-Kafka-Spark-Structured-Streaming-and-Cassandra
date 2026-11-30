"""Defaults for the single-broker local development setup."""

import math
import os
from dataclasses import dataclass
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DATASET = PROJECT_ROOT / "paysim.csv"
BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "financial-transactions"
PARTITIONS = 3
REPLICATION_FACTOR = 1


@dataclass(frozen=True)
class CassandraSettings:
    """Cassandra connection and schema settings for local development."""

    host: str = "localhost"
    port: int = 9042
    keyspace: str = "fraud_detection"
    table: str = "fraud_predictions"
    dashboard_table: str = "dashboard_predictions_by_hour"
    alerts_table: str = "fraud_alerts_by_hour"
    connect_timeout_seconds: float = 5.0
    request_timeout_seconds: float = 10.0
    connect_retries: int = 8
    retry_delay_seconds: float = 2.0
    username: str | None = None
    password: str | None = None

    @classmethod
    def from_env(cls) -> "CassandraSettings":
        settings = cls(
            host=os.getenv("CASSANDRA_HOST", "localhost"),
            port=int(os.getenv("CASSANDRA_PORT", "9042")),
            keyspace=os.getenv("CASSANDRA_KEYSPACE", "fraud_detection"),
            table=os.getenv("CASSANDRA_TABLE", "fraud_predictions"),
            dashboard_table=os.getenv(
                "CASSANDRA_DASHBOARD_TABLE",
                "dashboard_predictions_by_hour",
            ),
            alerts_table=os.getenv(
                "CASSANDRA_ALERTS_TABLE",
                "fraud_alerts_by_hour",
            ),
            connect_timeout_seconds=float(
                os.getenv("CASSANDRA_CONNECT_TIMEOUT_SECONDS", "5")
            ),
            request_timeout_seconds=float(
                os.getenv("CASSANDRA_REQUEST_TIMEOUT_SECONDS", "10")
            ),
            connect_retries=int(os.getenv("CASSANDRA_CONNECT_RETRIES", "8")),
            retry_delay_seconds=float(
                os.getenv("CASSANDRA_RETRY_DELAY_SECONDS", "2")
            ),
            username=os.getenv("CASSANDRA_USERNAME") or None,
            password=os.getenv("CASSANDRA_PASSWORD") or None,
        )
        if not settings.host.strip():
            raise ValueError("CASSANDRA_HOST must not be empty")
        if not 1 <= settings.port <= 65535:
            raise ValueError("CASSANDRA_PORT must be between 1 and 65535")
        if (
            not math.isfinite(settings.connect_timeout_seconds)
            or not math.isfinite(settings.request_timeout_seconds)
            or settings.connect_timeout_seconds <= 0
            or settings.request_timeout_seconds <= 0
        ):
            raise ValueError("Cassandra timeouts must be greater than zero")
        if settings.connect_retries < 1:
            raise ValueError("CASSANDRA_CONNECT_RETRIES must be at least one")
        if (
            not math.isfinite(settings.retry_delay_seconds)
            or settings.retry_delay_seconds < 0
        ):
            raise ValueError("CASSANDRA_RETRY_DELAY_SECONDS must not be negative")
        if (settings.username is None) != (settings.password is None):
            raise ValueError(
                "Set both CASSANDRA_USERNAME and CASSANDRA_PASSWORD when authentication is enabled"
            )
        return settings
