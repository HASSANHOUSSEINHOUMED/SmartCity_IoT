"""
ThresholdAlertOperator — Custom Airflow Operator
Vérifie les mesures récentes dans fact_measurement et génère des alertes
dans fact_alert lorsque les seuils warning/critical sont dépassés.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Sequence

from airflow.models.baseoperator import BaseOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


class ThresholdAlertOperator(BaseOperator):
    """
    Opérateur personnalisé qui vérifie les mesures des capteurs IoT
    contre des seuils warning/critical et insère les alertes dans fact_alert.

    :param postgres_conn_id: ID de la connexion PostgreSQL/TimescaleDB.
    :param metric_type: Type de capteur à vérifier (ex: air_quality_pm25).
    :param sensor_type_filter: Filtre SQL sur dim_sensor.sensor_type.
    :param warning_threshold: Seuil d'alerte warning.
    :param critical_threshold: Seuil d'alerte critical.
    :param lookback_minutes: Fenêtre de temps à analyser (en minutes).
    """

    template_fields: Sequence[str] = (
        "metric_type",
        "sensor_type_filter",
        "warning_threshold",
        "critical_threshold",
        "lookback_minutes",
    )

    ui_color = "#ff9800"
    ui_fgcolor = "#fff"

    def __init__(
        self,
        *,
        postgres_conn_id: str = "postgres_timescale",
        metric_type: str,
        sensor_type_filter: str,
        warning_threshold: float,
        critical_threshold: float,
        lookback_minutes: int = 15,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.postgres_conn_id = postgres_conn_id
        self.metric_type = metric_type
        self.sensor_type_filter = sensor_type_filter
        self.warning_threshold = warning_threshold
        self.critical_threshold = critical_threshold
        self.lookback_minutes = lookback_minutes

    def execute(self, context: Any) -> dict[str, int]:
        hook = PostgresHook(postgres_conn_id=self.postgres_conn_id)
        conn = hook.get_conn()

        since = datetime.now(timezone.utc) - timedelta(minutes=self.lookback_minutes)

        self.log.info(
            "Checking %s thresholds (warning=%.1f, critical=%.1f) since %s",
            self.metric_type,
            self.warning_threshold,
            self.critical_threshold,
            since.isoformat(),
        )

        # ---------------------------------------------------------------
        # 1. Récupérer les mesures récentes qui dépassent le seuil warning
        # ---------------------------------------------------------------
        query = """
            SELECT fm.ts, fm.sensor_id, fm.value
            FROM fact_measurement fm
            JOIN dim_sensor ds ON ds.sensor_id = fm.sensor_id
            WHERE ds.sensor_type = %s
              AND fm.ts >= %s
              AND fm.value >= %s
            ORDER BY fm.ts DESC
        """

        with conn.cursor() as cur:
            cur.execute(query, (self.sensor_type_filter, since, self.warning_threshold))
            rows = cur.fetchall()

        self.log.info("Found %d measurements exceeding warning threshold", len(rows))

        if not rows:
            return {"warnings": 0, "criticals": 0, "total_alerts": 0}

        # ---------------------------------------------------------------
        # 2. Classer chaque mesure en warning ou critical
        # ---------------------------------------------------------------
        alerts: list[tuple[str, str, str, float, float, str]] = []

        for ts, sensor_id, value in rows:
            if float(value) >= self.critical_threshold:
                severity = "critical"
                threshold = self.critical_threshold
            else:
                severity = "warning"
                threshold = self.warning_threshold

            alerts.append((str(ts), sensor_id, severity, float(value), threshold, self.metric_type))

        # ---------------------------------------------------------------
        # 3. Insérer les alertes dans fact_alert (avec dédoublonnage)
        #    On évite les doublons grâce à un NOT EXISTS sur le même
        #    sensor_id + ts + metric_type dans la dernière minute.
        # ---------------------------------------------------------------
        insert_sql = """
            INSERT INTO fact_alert (ts, sensor_id, severity, value, threshold, metric_type)
            SELECT %s, %s, %s, %s, %s, %s
            WHERE NOT EXISTS (
                SELECT 1 FROM fact_alert fa
                WHERE fa.sensor_id = %s
                  AND fa.metric_type = %s
                  AND fa.ts = %s
            )
        """

        warnings_count = 0
        criticals_count = 0

        with conn, conn.cursor() as cur:
            for ts, sensor_id, severity, value, threshold, metric_type in alerts:
                cur.execute(
                    insert_sql,
                    (ts, sensor_id, severity, value, threshold, metric_type,
                     sensor_id, metric_type, ts),
                )
                if cur.rowcount > 0:
                    if severity == "critical":
                        criticals_count += 1
                    else:
                        warnings_count += 1

        total = warnings_count + criticals_count
        self.log.info(
            "Inserted %d alerts (%d warnings, %d criticals) for %s",
            total, warnings_count, criticals_count, self.metric_type,
        )

        return {
            "warnings": warnings_count,
            "criticals": criticals_count,
            "total_alerts": total,
        }
