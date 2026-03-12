# config.py — Central configuration for Healthcare Anomaly Detection System

import os
from dotenv import load_dotenv

load_dotenv()

# ─── Database ────────────────────────────────────────────────────────────────
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:password@localhost:5432/healthcare_anomaly"
)

# ─── Kafka ────────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_VITALS_TOPIC      = "patient_vitals"
KAFKA_ALERTS_TOPIC      = "anomaly_alerts"
KAFKA_CONSUMER_GROUP    = "anomaly_detector_group"

# ─── Email Alerts ────────────────────────────────────────────────────────────
SMTP_HOST        = os.getenv("SMTP_HOST", "smtp.gmail.com")
SMTP_PORT        = int(os.getenv("SMTP_PORT", 587))
SMTP_USER        = os.getenv("SMTP_USER", "")
SMTP_PASSWORD    = os.getenv("SMTP_PASSWORD", "")
ALERT_RECIPIENTS = os.getenv("ALERT_RECIPIENTS", "admin@hospital.com").split(",")

# ─── Anomaly Detection ────────────────────────────────────────────────────────
ANOMALY_THRESHOLD_LOW    = 0.35
ANOMALY_THRESHOLD_MEDIUM = 0.60
ANOMALY_THRESHOLD_HIGH   = 0.80

# ─── Vital Signs — Normal Ranges ─────────────────────────────────────────────
VITAL_RANGES = {
    "heart_rate":      {"min": 60,   "max": 100,  "unit": "bpm"},
    "spo2":            {"min": 95,   "max": 100,  "unit": "%"},
    "temperature":     {"min": 36.1, "max": 37.2, "unit": "°C"},
    "systolic_bp":     {"min": 90,   "max": 140,  "unit": "mmHg"},
    "diastolic_bp":    {"min": 60,   "max": 90,   "unit": "mmHg"},
    "respiratory_rate":{"min": 12,   "max": 20,   "unit": "breaths/min"},
}

# ─── Model Paths ─────────────────────────────────────────────────────────────
MODEL_DIR           = os.path.join(os.path.dirname(__file__), "models", "saved")
AUTOENCODER_PATH    = os.path.join(MODEL_DIR, "autoencoder.keras")
ISOLATION_FOREST_PATH = os.path.join(MODEL_DIR, "isolation_forest.pkl")
SCALER_PATH         = os.path.join(MODEL_DIR, "scaler.pkl")

# ─── Flask ────────────────────────────────────────────────────────────────────
FLASK_SECRET_KEY = os.getenv("FLASK_SECRET_KEY", "healthcare-anomaly-secret-2024")
FLASK_DEBUG      = os.getenv("FLASK_DEBUG", "false").lower() == "true"
FLASK_HOST       = os.getenv("FLASK_HOST", "0.0.0.0")
FLASK_PORT       = int(os.getenv("FLASK_PORT", 5000))

# ─── Simulation ──────────────────────────────────────────────────────────────
SIMULATION_PATIENTS    = 10
SIMULATION_INTERVAL_SEC = 2.0
ANOMALY_INJECT_RATE    = 0.15   # 15 % of readings are anomalous
