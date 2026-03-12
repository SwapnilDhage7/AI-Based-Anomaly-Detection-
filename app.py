# app.py — Flask + SocketIO dashboard server

from __future__ import annotations

import logging
import os
import sys
import threading
import time
from datetime import datetime, timedelta

import eventlet
eventlet.monkey_patch()

from flask import Flask, jsonify, render_template, request
from flask_socketio import SocketIO, emit

# ─── Logging ─────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

# ─── App Setup ────────────────────────────────────────────────────────────────
BASE_DIR = os.path.dirname(__file__)
app = Flask(
    __name__,
    template_folder=os.path.join(BASE_DIR, "templates"),
    static_folder=os.path.join(BASE_DIR, "static"),
)

from config import FLASK_SECRET_KEY, FLASK_HOST, FLASK_PORT
app.config["SECRET_KEY"] = FLASK_SECRET_KEY

socketio = SocketIO(
    app,
    async_mode="eventlet",
    cors_allowed_origins="*",
    logger=False,
    engineio_logger=False,
)

# ─── Lazy-init pipeline objects ──────────────────────────────────────────────
_detector      = None
_alert_manager = None
_consumer      = None
_producer      = None
_pipeline_started = False
_pipeline_lock    = threading.Lock()


def _get_detector():
    global _detector
    if _detector is None:
        from models.anomaly_detector import AnomalyDetector
        from config import MODEL_DIR, AUTOENCODER_PATH, ISOLATION_FOREST_PATH
        _detector = AnomalyDetector()
        if not _detector.load(MODEL_DIR):
            logger.info("[App] Training anomaly models …")
            _detector.train()
            _detector.save(MODEL_DIR)
    return _detector


def _get_alert_manager():
    global _alert_manager
    if _alert_manager is None:
        from utils.alert_manager import AlertManager
        _alert_manager = AlertManager()
    return _alert_manager


def _start_pipeline():
    global _consumer, _producer, _pipeline_started
    with _pipeline_lock:
        if _pipeline_started:
            return
        _pipeline_started = True

    logger.info("[App] Starting streaming pipeline …")

    from kafka_producer import VitalSignsProducer
    from kafka_consumer import VitalSignsConsumer

    _producer = VitalSignsProducer()

    def _on_vital(data):
        socketio.emit("vital_update", data)

    def _on_alert(data):
        socketio.emit("anomaly_alert", data)

    _consumer = VitalSignsConsumer(
        detector      = _get_detector(),
        alert_manager = _get_alert_manager(),
        on_vital      = _on_vital,
        on_alert      = _on_alert,
    )
    _consumer.start_background()

    # Producer runs in its own greenlet
    def _run_producer():
        _producer.run_forever()

    eventlet.spawn(_run_producer)
    logger.info("[App] Pipeline running.")


# ─── Routes ──────────────────────────────────────────────────────────────────

@app.route("/")
def index():
    return render_template("dashboard.html")


@app.route("/api/vitals")
def api_vitals():
    from kafka_consumer import get_recent_vitals
    limit  = int(request.args.get("limit", 100))
    patient = request.args.get("patient_id")
    vitals = get_recent_vitals(limit)
    if patient:
        vitals = [v for v in vitals if v.get("patient_id") == patient]
    return jsonify({"data": vitals, "count": len(vitals)})


@app.route("/api/alerts")
def api_alerts():
    from kafka_consumer import get_recent_alerts
    limit    = int(request.args.get("limit", 50))
    severity = request.args.get("severity")
    alerts   = get_recent_alerts(limit)
    if severity:
        alerts = [a for a in alerts if a.get("severity") == severity.upper()]
    return jsonify({"data": alerts, "count": len(alerts)})


@app.route("/api/stats")
def api_stats():
    from kafka_consumer import get_stats
    stats = get_stats()
    if _consumer:
        stats["live_readings"]  = _consumer.readings_count
        stats["live_alerts"]    = _consumer.alerts_count
    stats["pipeline_active"] = _pipeline_started
    stats["timestamp"]       = datetime.utcnow().isoformat()
    return jsonify(stats)


@app.route("/api/patients")
def api_patients():
    from kafka_consumer import get_recent_vitals
    vitals = get_recent_vitals(500)
    patients = {}
    for v in vitals:
        pid = v.get("patient_id")
        if pid not in patients:
            patients[pid] = {"patient_id": pid, "last_seen": v.get("timestamp")}
        else:
            if v.get("timestamp", "") > patients[pid]["last_seen"]:
                patients[pid]["last_seen"] = v.get("timestamp")
    return jsonify({"data": list(patients.values())})


@app.route("/api/alerts/<int:alert_id>/acknowledge", methods=["POST"])
def acknowledge_alert(alert_id: int):
    from database import AnomalyAlert, SessionLocal, db_health_check
    if db_health_check():
        db = SessionLocal()
        try:
            alert = db.query(AnomalyAlert).get(alert_id)
            if alert:
                alert.acknowledged = True
                db.commit()
                return jsonify({"status": "ok", "id": alert_id})
            return jsonify({"error": "not found"}), 404
        finally:
            db.close()
    return jsonify({"status": "ok (demo mode)", "id": alert_id})


@app.route("/api/health")
def health():
    from database import db_health_check
    return jsonify({
        "status":        "healthy",
        "db_connected":  db_health_check(),
        "pipeline":      _pipeline_started,
        "timestamp":     datetime.utcnow().isoformat(),
    })


# ─── SocketIO Events ─────────────────────────────────────────────────────────

@socketio.on("connect")
def on_connect():
    logger.info(f"[WS] Client connected: {request.sid}")
    _start_pipeline()
    from kafka_consumer import get_recent_alerts, get_recent_vitals, get_stats
    emit("initial_data", {
        "vitals": get_recent_vitals(50),
        "alerts": get_recent_alerts(20),
        "stats":  get_stats(),
    })


@socketio.on("disconnect")
def on_disconnect():
    logger.info(f"[WS] Client disconnected: {request.sid}")


@socketio.on("request_stats")
def on_request_stats():
    from kafka_consumer import get_stats
    emit("stats_update", get_stats())


# ─── Entry point ─────────────────────────────────────────────────────────────

if __name__ == "__main__":
    from database import init_db
    init_db()
    logger.info(f"[App] Starting on http://{FLASK_HOST}:{FLASK_PORT}")
    socketio.run(
        app,
        host=FLASK_HOST,
        port=FLASK_PORT,
        debug=False,
        use_reloader=False,
    )
