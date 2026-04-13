"""
DAG : smartcity_sensors_offline_check
Schedule : */10 * * * *

Détecte les capteurs qui n'ont pas envoyé de données depuis 10 minutes.
Génère une alerte 'critical' de type 'sensor_offline' dans fact_alert.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


@dag(
    dag_id="smartcity_sensors_offline_check",
    schedule="*/10 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["smartcity", "alerting", "monitoring", "j3"],
    doc_md=__doc__,
)
def smartcity_sensors_offline_check():

    @task()
    def detect_offline_sensors() -> dict:
        """
        Détecte les capteurs actifs qui n'ont pas envoyé de mesure
        depuis plus de 10 minutes et insère des alertes sensor_offline.
        """
        hook = PostgresHook(postgres_conn_id="postgres_timescale")
        conn = hook.get_conn()

        threshold_time = datetime.now(timezone.utc) - timedelta(minutes=10)

        # -----------------------------------------------------------------
        # 1. Trouver les capteurs actifs sans mesure récente
        # -----------------------------------------------------------------
        query_offline = """
            SELECT ds.sensor_id, ds.sensor_type, ds.location_id,
                   MAX(fm.ts) AS last_seen
            FROM dim_sensor ds
            LEFT JOIN fact_measurement fm ON fm.sensor_id = ds.sensor_id
                AND fm.ts >= %s
            WHERE ds.is_active = TRUE
            GROUP BY ds.sensor_id, ds.sensor_type, ds.location_id
            HAVING MAX(fm.ts) IS NULL
        """

        with conn.cursor() as cur:
            cur.execute(query_offline, (threshold_time,))
            offline_sensors = cur.fetchall()

        print(f"Found {len(offline_sensors)} offline sensors (no data since {threshold_time.isoformat()})")

        if not offline_sensors:
            return {"offline_count": 0, "alerts_inserted": 0}

        # -----------------------------------------------------------------
        # 2. Insérer les alertes sensor_offline (avec dédoublonnage)
        #    On n'insère pas si une alerte sensor_offline non résolue
        #    existe déjà pour ce capteur dans les 30 dernières minutes.
        # -----------------------------------------------------------------
        dedup_window = datetime.now(timezone.utc) - timedelta(minutes=30)

        insert_sql = """
            INSERT INTO fact_alert (ts, sensor_id, severity, value, threshold, metric_type)
            SELECT NOW(), %s, 'critical', 0, 0, 'sensor_offline'
            WHERE NOT EXISTS (
                SELECT 1 FROM fact_alert fa
                WHERE fa.sensor_id = %s
                  AND fa.metric_type = 'sensor_offline'
                  AND fa.resolved = FALSE
                  AND fa.ts >= %s
            )
        """

        alerts_inserted = 0
        with conn, conn.cursor() as cur:
            for sensor_id, sensor_type, location_id, last_seen in offline_sensors:
                cur.execute(insert_sql, (sensor_id, sensor_id, dedup_window))
                if cur.rowcount > 0:
                    alerts_inserted += 1
                    print(f"  OFFLINE: {sensor_id} ({sensor_type}) @ {location_id}")

        print(f"Inserted {alerts_inserted} new offline alerts")
        return {
            "offline_count": len(offline_sensors),
            "alerts_inserted": alerts_inserted,
        }

    @task()
    def resolve_back_online() -> dict:
        """
        Résout automatiquement les alertes sensor_offline pour les capteurs
        qui ont envoyé des données récemment (dans les 5 dernières minutes).
        """
        hook = PostgresHook(postgres_conn_id="postgres_timescale")
        conn = hook.get_conn()

        recent_window = datetime.now(timezone.utc) - timedelta(minutes=5)

        resolve_sql = """
            UPDATE fact_alert fa
            SET resolved = TRUE
            WHERE fa.metric_type = 'sensor_offline'
              AND fa.resolved = FALSE
              AND EXISTS (
                  SELECT 1 FROM fact_measurement fm
                  WHERE fm.sensor_id = fa.sensor_id
                    AND fm.ts >= %s
              )
        """

        with conn, conn.cursor() as cur:
            cur.execute(resolve_sql, (recent_window,))
            resolved_count = cur.rowcount

        print(f"Resolved {resolved_count} sensor_offline alerts (sensors back online)")
        return {"resolved_count": resolved_count}

    # detect_offline puis resolve
    detect_result = detect_offline_sensors()
    resolve_result = resolve_back_online()
    detect_result >> resolve_result


smartcity_sensors_offline_check()
