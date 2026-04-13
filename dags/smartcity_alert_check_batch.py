"""
DAG : smartcity_alert_check_batch
Schedule : */15 * * * *

Vérifie les seuils réglementaires (PM2.5, NO2, bruit) sur les mesures
récentes et insère les alertes dans fact_alert via le ThresholdAlertOperator.

Seuils réglementaires :
  - PM2.5 : warning=25 µg/m³, critical=50 µg/m³
  - NO2   : warning=100 µg/m³, critical=200 µg/m³
  - Bruit : warning=65 dB, critical=80 dB
"""

from __future__ import annotations

import os
import sys
from datetime import datetime

from airflow.decorators import dag, task

# Ajout du chemin plugins pour import du custom operator
sys.path.append(os.path.join(os.path.dirname(__file__), "..", "plugins"))

from operators.threshold_alert_operator import ThresholdAlertOperator


@dag(
    dag_id="smartcity_alert_check_batch",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["smartcity", "alerting", "j3"],
    doc_md=__doc__,
)
def smartcity_alert_check_batch():
    # -------------------------------------------------------------------
    # Tâche 1 : Vérification PM2.5
    # -------------------------------------------------------------------
    check_pm25 = ThresholdAlertOperator(
        task_id="check_pm25_thresholds",
        postgres_conn_id="postgres_timescale",
        metric_type="air_quality_pm25",
        sensor_type_filter="air_quality_pm25",
        warning_threshold=25.0,
        critical_threshold=50.0,
        lookback_minutes=15,
    )

    # -------------------------------------------------------------------
    # Tâche 2 : Vérification NO2
    # -------------------------------------------------------------------
    check_no2 = ThresholdAlertOperator(
        task_id="check_no2_thresholds",
        postgres_conn_id="postgres_timescale",
        metric_type="air_quality_no2",
        sensor_type_filter="air_quality_no2",
        warning_threshold=100.0,
        critical_threshold=200.0,
        lookback_minutes=15,
    )

    # -------------------------------------------------------------------
    # Tâche 3 : Vérification Bruit
    # -------------------------------------------------------------------
    check_noise = ThresholdAlertOperator(
        task_id="check_noise_thresholds",
        postgres_conn_id="postgres_timescale",
        metric_type="noise_level",
        sensor_type_filter="noise_level",
        warning_threshold=65.0,
        critical_threshold=80.0,
        lookback_minutes=15,
    )

    # -------------------------------------------------------------------
    # Tâche 4 : Résumé des alertes générées
    # -------------------------------------------------------------------
    @task()
    def summarize_alerts(pm25_result, no2_result, noise_result) -> dict:
        """Agrège les résultats des 3 vérifications de seuils."""
        total_warnings = (
            pm25_result["warnings"] + no2_result["warnings"] + noise_result["warnings"]
        )
        total_criticals = (
            pm25_result["criticals"] + no2_result["criticals"] + noise_result["criticals"]
        )
        summary = {
            "pm25": pm25_result,
            "no2": no2_result,
            "noise": noise_result,
            "total_warnings": total_warnings,
            "total_criticals": total_criticals,
            "total_alerts": total_warnings + total_criticals,
        }
        print(f"=== Alert Summary ===")
        print(f"PM2.5  : {pm25_result['total_alerts']} alerts")
        print(f"NO2    : {no2_result['total_alerts']} alerts")
        print(f"Noise  : {noise_result['total_alerts']} alerts")
        print(f"TOTAL  : {summary['total_alerts']} ({total_warnings} warnings, {total_criticals} criticals)")
        return summary

    # Les 3 vérifications tournent en parallèle, puis résumé
    pm25_result = check_pm25
    no2_result = check_no2
    noise_result = check_noise

    summarize_alerts(
        pm25_result=pm25_result.output,
        no2_result=no2_result.output,
        noise_result=noise_result.output,
    )


smartcity_alert_check_batch()
