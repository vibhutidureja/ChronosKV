from __future__ import annotations

import importlib
import os
from pathlib import Path

from fastapi.testclient import TestClient


def test_internal_fastapi_endpoints_and_chaos(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("NODE_ID", "node-test")
    monkeypatch.setenv("WAL_PATH", str(tmp_path / "wal.log"))
    monkeypatch.setenv("CHRONOS_WAL_FSYNC", "false")

    import app.main as main_mod
    importlib.reload(main_mod)
    client = TestClient(main_mod.app)

    assert client.get("/internal/health").status_code == 200

    put_resp = client.post(
        "/internal/put",
        json={
            "key": "order:99",
            "value": '{"total":42}',
            "tags": ["checkout", "vip"],
            "vector_clock": {"coordinator": 1},
            "timestamp_ms": 123456,
            "deleted": False,
        },
    )
    assert put_resp.status_code == 200
    assert put_resp.json()["wal_offset"] == 1

    get_resp = client.get("/internal/get/order:99")
    assert get_resp.status_code == 200
    assert get_resp.json()["found"] is True
    assert get_resp.json()["entry"]["value"] == '{"total":42}'

    query_resp = client.get("/internal/query", params={"tag": "vip"})
    assert query_resp.status_code == 200
    assert len(query_resp.json()["entries"]) == 1

    # Simulate failure -> endpoints return 503 until recovered
    assert client.post("/internal/chaos/fail").status_code == 200
    assert client.get("/internal/health").status_code == 503
    assert client.get("/internal/get/order:99").status_code == 503

    assert client.post("/internal/chaos/recover").status_code == 200
    assert client.get("/internal/health").status_code == 200

    metrics_resp = client.get("/internal/metrics")
    assert metrics_resp.status_code == 200
    assert metrics_resp.json()["active_keys"] == 1
