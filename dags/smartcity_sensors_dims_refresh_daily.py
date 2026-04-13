from __future__ import annotations

from datetime import datetime
import os
import sys

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

sys.path.append(os.path.join(os.path.dirname(__file__), "..", "plugins"))
from hooks.sensor_api_hook import SensorAPIHook


def _normalize_location(sensor: dict) -> tuple[str, str, str, float, float]:
    location_id = str(
        sensor.get("location_id")
        or (sensor.get("location") or {}).get("location_id")
        or (sensor.get("location") or {}).get("id")
        or f"unknown-{sensor.get('sensor_id', 'na')}"
    )
    location = sensor.get("location") or {}
    district = str(sensor.get("district") or location.get("district") or "unknown")
    zone_type = str(sensor.get("zone_type") or location.get("zone_type") or "urban")
    latitude = float(sensor.get("latitude", location.get("latitude", 0.0)) or 0.0)
    longitude = float(sensor.get("longitude", location.get("longitude", 0.0)) or 0.0)
    return location_id, district, zone_type, latitude, longitude


@dag(
    dag_id="smartcity_sensors_dims_refresh_daily",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["smartcity", "dims", "j3"],
)
def smartcity_sensors_dims_refresh_daily():
    @task()
    def refresh_dims() -> dict[str, int]:
        api_hook = SensorAPIHook(sensor_api_conn_id="sensor_api")
        pg_hook = PostgresHook(postgres_conn_id="postgres_timescale")
        sensors = api_hook.get_sensors()

        dim_locations: list[tuple[str, str, str, float, float]] = []
        dim_sensors: list[tuple[str, str, str, str, bool]] = []

        seen_locations: set[str] = set()
        for sensor in sensors:
            sensor_id = str(sensor.get("sensor_id") or sensor.get("id") or "").strip()
            if not sensor_id:
                continue

            sensor_type = str(sensor.get("sensor_type") or sensor.get("type") or "unknown")
            installed_date = str(sensor.get("installed_date") or "2024-01-01")
            is_active = bool(sensor.get("is_active", True))

            location_id, district, zone_type, latitude, longitude = _normalize_location(sensor)
            if location_id not in seen_locations:
                dim_locations.append((location_id, district, zone_type, latitude, longitude))
                seen_locations.add(location_id)

            dim_sensors.append(
                (sensor_id, sensor_type, location_id, installed_date, is_active)
            )

        conn = pg_hook.get_conn()
        with conn, conn.cursor() as cur:
            if dim_locations:
                cur.executemany(
                    """
                    INSERT INTO dim_location (location_id, district, zone_type, latitude, longitude)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (location_id) DO UPDATE SET
                        district = EXCLUDED.district,
                        zone_type = EXCLUDED.zone_type,
                        latitude = EXCLUDED.latitude,
                        longitude = EXCLUDED.longitude
                    """,
                    dim_locations,
                )

            if dim_sensors:
                cur.executemany(
                    """
                    INSERT INTO dim_sensor (
                        sensor_id, sensor_type, location_id, installed_date, is_active
                    )
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (sensor_id) DO UPDATE SET
                        sensor_type = EXCLUDED.sensor_type,
                        location_id = EXCLUDED.location_id,
                        installed_date = EXCLUDED.installed_date,
                        is_active = EXCLUDED.is_active
                    """,
                    dim_sensors,
                )

        return {"locations_upserted": len(dim_locations), "sensors_upserted": len(dim_sensors)}

    refresh_dims()


smartcity_sensors_dims_refresh_daily()

