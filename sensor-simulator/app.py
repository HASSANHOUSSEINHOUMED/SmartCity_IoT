"""
Sensor Simulator - SmartCity IoT
Simule les 320 capteurs IoT de la ville de Lyon.
Expose une API REST pour que le SensorAPIHook d'Airflow puisse recuperer les mesures.
"""

import os
import math
import random
from datetime import datetime, timezone, timedelta
from functools import wraps
from flask import Flask, jsonify, request

app = Flask(__name__)

API_TOKEN = os.environ.get("API_TOKEN", "smartcity-token-2026")

# ---------------------------------------------------------------------------
# Capteurs disponibles (echantillon des 320 capteurs deployes)
# ---------------------------------------------------------------------------
SENSORS = [
    {"sensor_id": "SENS-AIR-PM25-01", "sensor_type": "air_quality_pm25", "location_id": "LOC-01", "is_active": True},
    {"sensor_id": "SENS-AIR-PM25-02", "sensor_type": "air_quality_pm25", "location_id": "LOC-03", "is_active": True},
    {"sensor_id": "SENS-AIR-PM25-03", "sensor_type": "air_quality_pm25", "location_id": "LOC-04", "is_active": True},
    {"sensor_id": "SENS-AIR-PM25-04", "sensor_type": "air_quality_pm25", "location_id": "LOC-05", "is_active": True},
    {"sensor_id": "SENS-AIR-NO2-01",  "sensor_type": "air_quality_no2",  "location_id": "LOC-01", "is_active": True},
    {"sensor_id": "SENS-AIR-NO2-02",  "sensor_type": "air_quality_no2",  "location_id": "LOC-03", "is_active": True},
    {"sensor_id": "SENS-AIR-NO2-03",  "sensor_type": "air_quality_no2",  "location_id": "LOC-04", "is_active": True},
    {"sensor_id": "SENS-TRAF-01",     "sensor_type": "traffic_density",  "location_id": "LOC-01", "is_active": True},
    {"sensor_id": "SENS-TRAF-02",     "sensor_type": "traffic_density",  "location_id": "LOC-02", "is_active": True},
    {"sensor_id": "SENS-TRAF-03",     "sensor_type": "traffic_density",  "location_id": "LOC-03", "is_active": True},
    {"sensor_id": "SENS-TRAF-04",     "sensor_type": "traffic_density",  "location_id": "LOC-06", "is_active": True},
    {"sensor_id": "SENS-TRAF-05",     "sensor_type": "traffic_density",  "location_id": "LOC-07", "is_active": True},
    {"sensor_id": "SENS-NOISE-01",    "sensor_type": "noise_level",      "location_id": "LOC-01", "is_active": True},
    {"sensor_id": "SENS-NOISE-02",    "sensor_type": "noise_level",      "location_id": "LOC-02", "is_active": True},
    {"sensor_id": "SENS-NOISE-03",    "sensor_type": "noise_level",      "location_id": "LOC-06", "is_active": True},
    {"sensor_id": "SENS-TEMP-01",     "sensor_type": "temperature",      "location_id": "LOC-01", "is_active": True},
    {"sensor_id": "SENS-TEMP-02",     "sensor_type": "temperature",      "location_id": "LOC-03", "is_active": True},
    {"sensor_id": "SENS-TEMP-03",     "sensor_type": "temperature",      "location_id": "LOC-04", "is_active": True},
    {"sensor_id": "SENS-TEMP-04",     "sensor_type": "temperature",      "location_id": "LOC-07", "is_active": True},
    {"sensor_id": "SENS-TEMP-05",     "sensor_type": "temperature",      "location_id": "LOC-08", "is_active": True},
]

UNITS = {
    "air_quality_pm25": "µg/m³",
    "air_quality_no2":  "µg/m³",
    "traffic_density":  "veh/h",
    "noise_level":      "dB",
    "temperature":      "°C",
}


def require_token(f):
    """Verifie le Bearer token sur chaque endpoint."""
    @wraps(f)
    def decorated(*args, **kwargs):
        auth = request.headers.get("Authorization", "")
        if auth != f"Bearer {API_TOKEN}":
            return jsonify({"error": "Unauthorized"}), 401
        return f(*args, **kwargs)
    return decorated


def generate_value(sensor_type: str, ts: datetime) -> float:
    """
    Genere une valeur realiste selon le type de capteur et l'heure.
    Les courbes suivent des patterns journaliers realistes.
    """
    hour = ts.hour
    # Coefficient heure de pointe (7h-9h et 17h-19h)
    rush_hour = (
        math.exp(-0.5 * ((hour - 8) / 1.5) ** 2) +
        math.exp(-0.5 * ((hour - 18) / 1.5) ** 2)
    )
    noise = random.uniform(-0.05, 0.05)

    if sensor_type == "air_quality_pm25":
        base = 15 + 25 * rush_hour
        return round(max(5, base * (1 + noise)), 2)

    elif sensor_type == "air_quality_no2":
        base = 40 + 80 * rush_hour
        return round(max(10, base * (1 + noise)), 2)

    elif sensor_type == "traffic_density":
        base = 200 + 1600 * rush_hour
        return round(max(50, base * (1 + noise * 2)), 0)

    elif sensor_type == "noise_level":
        base = 50 + 20 * rush_hour
        return round(max(35, base * (1 + noise)), 1)

    elif sensor_type == "temperature":
        # Courbe journaliere : min a 6h, max a 14h
        base = 12 + 10 * math.sin(math.pi * (hour - 6) / 12)
        return round(base * (1 + noise * 0.1), 1)

    return 0.0


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

@app.route("/health")
def health():
    return jsonify({"status": "ok", "service": "sensor-simulator"})


@app.route("/sensors")
@require_token
def get_sensors():
    """Retourne la liste de tous les capteurs."""
    sensor_type = request.args.get("sensor_type")
    sensors = SENSORS
    if sensor_type:
        sensors = [s for s in sensors if s["sensor_type"] == sensor_type]
    return jsonify(sensors)


@app.route("/measurements")
@require_token
def get_measurements():
    """
    Retourne les mesures depuis une date donnee.
    Params:
        since    : ISO 8601 (ex: 2026-04-10T09:00:00Z)
        sensor_type : filtre optionnel sur le type de capteur
        limit    : nombre max de mesures (default 1000)
    """
    since_str = request.args.get("since")
    sensor_type = request.args.get("sensor_type")
    limit = int(request.args.get("limit", 1000))

    if not since_str:
        return jsonify({"error": "Parametre 'since' obligatoire (ISO 8601)"}), 400

    try:
        since = datetime.fromisoformat(since_str.replace("Z", "+00:00"))
        if since.tzinfo is None:
            since = since.replace(tzinfo=timezone.utc)
    except ValueError:
        return jsonify({"error": "Format 'since' invalide. Utiliser ISO 8601"}), 400

    now = datetime.now(timezone.utc)
    sensors = SENSORS
    if sensor_type:
        sensors = [s for s in sensors if s["sensor_type"] == sensor_type]

    measurements = []
    # Genere une mesure toutes les 5 secondes entre since et now
    interval = timedelta(seconds=5)
    current = since

    while current <= now and len(measurements) < limit:
        for sensor in sensors:
            value = generate_value(sensor["sensor_type"], current)
            measurements.append({
                "ts":          current.isoformat(),
                "sensor_id":   sensor["sensor_id"],
                "sensor_type": sensor["sensor_type"],
                "value":       value,
                "unit":        UNITS[sensor["sensor_type"]],
            })
        current += interval

    # Trier par timestamp et limiter
    measurements.sort(key=lambda x: x["ts"])
    return jsonify(measurements[:limit])


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5001, debug=False)
