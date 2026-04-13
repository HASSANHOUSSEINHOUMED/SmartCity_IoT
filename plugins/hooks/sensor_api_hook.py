from __future__ import annotations

from datetime import datetime
from typing import Any
import json
import os

import httpx

try:
    from airflow.hooks.base import BaseHook
except ModuleNotFoundError:  # pragma: no cover - facilite les tests hors Airflow
    class BaseHook:  # type: ignore[override]
        def get_connection(self, conn_id: str):
            raise NotImplementedError(f"Connection lookup is unavailable for {conn_id}")


class SensorAPIHook(BaseHook):
    """
    Hook HTTP pour interroger l'API du simulateur SmartCity.

    La connexion Airflow attendue est `sensor_api` avec:
    - host: URL de base (ex: http://sensor-simulator:5000)
    - password ou extra.token: Bearer token
    - extra.timeout (optionnel): timeout en secondes
    """

    conn_name_attr = "sensor_api_conn_id"
    default_conn_name = "sensor_api"
    conn_type = "http"
    hook_name = "Sensor API"

    def __init__(self, sensor_api_conn_id: str = default_conn_name) -> None:
        super().__init__()
        self.sensor_api_conn_id = sensor_api_conn_id
        self._client: httpx.Client | None = None

    def get_conn(self) -> httpx.Client:
        if self._client is not None:
            return self._client

        conn = self.get_connection(self.sensor_api_conn_id)
        base_url = (conn.host or "").strip()
        if not base_url:
            base_url = (
                conn.extra_dejson.get("base_url")
                or conn.extra_dejson.get("endpoint_url")
                or os.getenv("AIRFLOW_VAR_API_BASE_URL", "")
            ).strip()
        if not base_url:
            # Certaines definitions URI HTTP Airflow placent l'hote dans `login`.
            base_url = (getattr(conn, "login", "") or "").strip()
            if base_url and not base_url.startswith(("http://", "https://")):
                schema = (getattr(conn, "schema", "") or "http").strip() or "http"
                base_url = f"{schema}://{base_url}"
        if not base_url:
            raise ValueError(
                f"Connection `{self.sensor_api_conn_id}` must define a host/base URL."
            )

        token = (conn.password or conn.extra_dejson.get("token", "")).strip()
        timeout = float(conn.extra_dejson.get("timeout", 20))

        headers: dict[str, str] = {"Accept": "application/json"}
        extra_headers = conn.extra_dejson.get("headers")
        if isinstance(extra_headers, str):
            try:
                extra_headers = json.loads(extra_headers)
            except json.JSONDecodeError:
                extra_headers = {}
        if isinstance(extra_headers, dict):
            headers.update({str(k): str(v) for k, v in extra_headers.items()})
        if token and "Authorization" not in headers and "authorization" not in headers:
            headers["Authorization"] = f"Bearer {token}"

        self._client = httpx.Client(base_url=base_url, headers=headers, timeout=timeout)
        return self._client

    def get_measurements(
        self, since: datetime, sensor_type: str | None = None
    ) -> list[dict[str, Any]]:
        client = self.get_conn()
        params: dict[str, str] = {"since": since.isoformat()}
        if sensor_type:
            params["sensor_type"] = sensor_type

        response = client.get("/measurements", params=params)
        response.raise_for_status()
        payload = response.json()

        if isinstance(payload, dict):
            payload = payload.get("data", [])
        if not isinstance(payload, list):
            raise ValueError("Unexpected /measurements response format")
        return payload

    def get_sensors(self) -> list[dict[str, Any]]:
        client = self.get_conn()
        response = client.get("/sensors")
        response.raise_for_status()
        payload = response.json()

        if isinstance(payload, dict):
            payload = payload.get("data", [])
        if not isinstance(payload, list):
            raise ValueError("Unexpected /sensors response format")
        return payload

