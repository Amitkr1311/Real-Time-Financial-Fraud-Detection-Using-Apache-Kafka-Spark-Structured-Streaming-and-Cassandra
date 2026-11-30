"""Exercise the Streamlit page's startup and Cassandra-outage UI path."""

from __future__ import annotations

import os
from pathlib import Path

from streamlit.testing.v1 import AppTest


def main() -> None:
    mode = os.getenv("DASHBOARD_SMOKE_MODE", "unavailable")
    if mode == "unavailable":
        os.environ["CASSANDRA_HOST"] = "127.0.0.1"
        os.environ["CASSANDRA_PORT"] = "1"
        os.environ["CASSANDRA_KEYSPACE"] = "fraud_detection"
    app = AppTest.from_file(str(Path(__file__).with_name("app.py"))).run(
        timeout=30
    )
    if app.exception:
        raise AssertionError(f"Streamlit page raised: {app.exception}")
    assert app.title[0].value == "Financial Fraud Detection & Monitoring System"
    if mode == "unavailable":
        assert any("Cassandra unavailable" in item.value for item in app.sidebar.error)
        assert any("No prediction records" in item.value for item in app.info)
        print(
            "STREAMLIT_SMOKE startup=PASS title=PASS "
            "outage_warning=PASS empty_state=PASS"
        )
    elif mode == "live":
        assert any("Cassandra connected" in item.value for item in app.sidebar.success)
        assert len(app.metric) == 6
        assert int(app.metric[0].value) > 0
        assert app.get("plotly_chart")
        print(
            "STREAMLIT_SMOKE live_connection=PASS "
            "kpis=PASS charts=PASS actual_records=PASS"
        )
    else:
        raise ValueError(f"Unsupported DASHBOARD_SMOKE_MODE: {mode}")


if __name__ == "__main__":
    main()
