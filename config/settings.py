"""Defaults for the single-broker local development setup."""

from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DATASET = PROJECT_ROOT / "paysim.csv"
BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "financial-transactions"
PARTITIONS = 3
REPLICATION_FACTOR = 1
