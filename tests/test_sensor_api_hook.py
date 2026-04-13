from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace

import httpx

from plugins.hooks.sensor_api_hook import SensorAPIHook


def _fake_conn(host: str = "http://sensor-simulator:5000", token: str = "abc123"):
    return SimpleNamespace(host=host, password=token, extra_dejson={})


def test_get_sensors_uses_bearer_token(monkeypatch):
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/sensors"
        assert request.headers.get("Authorization") == "Bearer abc123"
        return httpx.Response(200, json=[{"sensor_id": "S-001", "type": "air_quality_pm25"}])

    client = httpx.Client(
        base_url="http://sensor-simulator:5000",
        transport=httpx.MockTransport(handler),
        headers={"Authorization": "Bearer abc123", "Accept": "application/json"},
    )
    hook = SensorAPIHook(sensor_api_conn_id="sensor_api")
    monkeypatch.setattr(SensorAPIHook, "get_connection", lambda self, _: _fake_conn())
    hook._client = client

    sensors = hook.get_sensors()
    assert len(sensors) == 1
    assert sensors[0]["sensor_id"] == "S-001"


def test_get_measurements_sends_since_and_type(monkeypatch):
    since = datetime(2026, 4, 10, 10, 0, tzinfo=timezone.utc)

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/measurements"
        assert request.url.params.get("since") == since.isoformat()
        assert request.url.params.get("sensor_type") == "air_quality_pm25"
        return httpx.Response(
            200,
            json=[{"ts": since.isoformat(), "sensor_id": "S-001", "value": 42.0, "unit": "ug/m3"}],
        )

    client = httpx.Client(
        base_url="http://sensor-simulator:5000", transport=httpx.MockTransport(handler)
    )
    hook = SensorAPIHook(sensor_api_conn_id="sensor_api")
    monkeypatch.setattr(SensorAPIHook, "get_connection", lambda self, _: _fake_conn())
    hook._client = client

    rows = hook.get_measurements(since=since, sensor_type="air_quality_pm25")
    assert len(rows) == 1
    assert rows[0]["sensor_id"] == "S-001"

