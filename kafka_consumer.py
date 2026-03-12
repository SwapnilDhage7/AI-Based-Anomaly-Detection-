# kafka_consumer.py — Consumes vitals, runs anomaly detection, persists alerts

from __future__ import annotations

import json
import logging
import threading
import time
from datetime import datetime
from typing import Callable, Dict, List, Optional

logger = logging.getLogger(__name__)

try:
    from kafka import KafkaConsumer as _KafkaConsumer
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False

from config import (
    ANOMALY_THRESHOLD_LOW,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CONSUMER_GROUP,
    KAFKA_VITALS_TOPIC,
)
from database import AnomalyAlert, PatientVital, SessionLocal, db_health_check
from kafka_producer import bus_receive_all
from models.anomaly_detector import AnomalyDetector
from utils.alert_manager import AlertManager


# ─── In-memory fallback storage ──────────────────────────────────────────────

_mem_vitals: List[Dict]  = []
_mem_alerts: List[Dict]  = []
_mem_lock = threading.Lock()


def get_recent_vitals(limit: int = 100) -> List[Dict]:
    if db_health_check():
        db = SessionLocal()
        try:
            rows = (
                db.query(PatientVital)
                .order_by(PatientVital.timestamp.desc())
                .limit(limit)
                .all()
            )
            return [r.to_dict() for r in rows]
        finally:
            db.close()
    with _mem_lock:
        return list(reversed(_mem_vitals[-limit:]))


def get_recent_alerts(limit: int = 50) -> List[Dict]:
    if db_health_check():
        db = SessionLocal()
        try:
            rows = (
                db.query(AnomalyAlert)
                .order_by(AnomalyAlert.timestamp.desc())
                .limit(limit)
                .all()
            )
            return [r.to_dict() for r in rows]
        finally:
            db.close()
    with _mem_lock:
        return list(reversed(_mem_alerts[-limit:]))


def get_stats() -> Dict:
    if db_health_check():
        db = SessionLocal()
        try:
            total  = db.query(PatientVital).count()
            alerts = db.query(AnomalyAlert).count()
            high   = db.query(AnomalyAlert).filter(AnomalyAlert.severity == "HIGH").count()
            med    = db.query(AnomalyAlert).filter(AnomalyAlert.severity == "MEDIUM").count()
            low    = db.query(AnomalyAlert).filter(AnomalyAlert.severity == "LOW").count()
        finally:
            db.close()
    else:
        with _mem_lock:
            total  = len(_mem_vitals)
            alerts = len(_mem_alerts)
            high   = sum(1 for a in _mem_alerts if a.get("severity") == "HIGH")
            med    = sum(1 for a in _mem_alerts if a.get("severity") == "MEDIUM")
            low    = sum(1 for a in _mem_alerts if a.get("severity") == "LOW")
    return {
        "total_readings":  total,
        "total_anomalies": alerts,
        "high_alerts":     high,
        "medium_alerts":   med,
        "low_alerts":      low,
        "anomaly_rate":    round(alerts / max(total, 1) * 100, 2),
    }


# ─── Consumer ────────────────────────────────────────────────────────────────

class VitalSignsConsumer:
    """
    Consumes raw vital-sign messages, runs anomaly detection,
    persists results, and emits real-time callbacks.
    """

    def __init__(
        self,
        detector: AnomalyDetector,
        alert_manager: AlertManager,
        on_vital: Optional[Callable[[Dict], None]] = None,
        on_alert: Optional[Callable[[Dict], None]] = None,
    ):
        self.detector      = detector
        self.alert_manager = alert_manager
        self.on_vital      = on_vital   # SocketIO emit callback
        self.on_alert      = on_alert
        self._stop         = threading.Event()
        self._use_kafka    = False
        self._kafka_consumer = None
        self._readings_count = 0
        self._alerts_count   = 0

        if KAFKA_AVAILABLE:
            try:
                self._kafka_consumer = _KafkaConsumer(
                    KAFKA_VITALS_TOPIC,
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                    group_id=KAFKA_CONSUMER_GROUP,
                    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                    auto_offset_reset="latest",
                    consumer_timeout_ms=500,
                )
                self._use_kafka = True
                logger.info("[Consumer] Connected to Kafka.")
            except Exception as exc:
                logger.warning(f"[Consumer] Kafka unavailable ({exc}); using in-process bus.")

    # ── Processing ───────────────────────────────────────────────────────────

    def _process(self, raw: Dict) -> None:
        """Full pipeline for one vital-sign reading."""
        self._readings_count += 1

        # 1. Persist raw reading
        vital_record = self._save_vital(raw)

        # 2. Run anomaly detection
        result = self.detector.predict(raw)

        # 3. Emit vital update to dashboard
        enriched = {**vital_record, **result}
        if self.on_vital:
            self.on_vital(enriched)

        # 4. Handle anomaly
        if result["is_anomaly"] or result["anomaly_score"] >= ANOMALY_THRESHOLD_LOW:
            self._alerts_count += 1
            alert_record = self._save_alert(raw, result)
            if self.on_alert:
                self.on_alert(alert_record)
            # Send email for HIGH severity
            if result["severity"] == "HIGH":
                threading.Thread(
                    target=self.alert_manager.send_email_alert,
                    args=(alert_record,),
                    daemon=True,
                ).start()

    def _save_vital(self, raw: Dict) -> Dict:
        record = {
            "patient_id":       raw.get("patient_id", "UNKNOWN"),
            "timestamp":        raw.get("timestamp", datetime.utcnow().isoformat()),
            "heart_rate":       raw.get("heart_rate"),
            "spo2":             raw.get("spo2"),
            "temperature":      raw.get("temperature"),
            "systolic_bp":      raw.get("systolic_bp"),
            "diastolic_bp":     raw.get("diastolic_bp"),
            "respiratory_rate": raw.get("respiratory_rate"),
        }
        if db_health_check():
            db = SessionLocal()
            try:
                obj = PatientVital(**record)
                db.add(obj)
                db.commit()
                record["id"] = obj.id
            except Exception as exc:
                logger.error(f"[Consumer] DB save vital error: {exc}")
                db.rollback()
            finally:
                db.close()
        else:
            with _mem_lock:
                record["id"] = len(_mem_vitals) + 1
                _mem_vitals.append(record)
        return record

    def _save_alert(self, raw: Dict, result: Dict) -> Dict:
        description = self._build_description(raw, result)
        record = {
            "patient_id":         raw.get("patient_id", "UNKNOWN"),
            "timestamp":          raw.get("timestamp", datetime.utcnow().isoformat()),
            "severity":           result["severity"],
            "anomaly_score":      result["anomaly_score"],
            "autoencoder_score":  result.get("autoencoder_score", 0),
            "isolation_score":    result.get("isolation_score", 0),
            "heart_rate":         raw.get("heart_rate"),
            "spo2":               raw.get("spo2"),
            "temperature":        raw.get("temperature"),
            "systolic_bp":        raw.get("systolic_bp"),
            "diastolic_bp":       raw.get("diastolic_bp"),
            "respiratory_rate":   raw.get("respiratory_rate"),
            "description":        description,
            "affected_vitals":    ", ".join(result.get("affected_vitals", [])),
            "email_sent":         False,
            "acknowledged":       False,
        }
        if db_health_check():
            db = SessionLocal()
            try:
                obj = AnomalyAlert(**record)
                db.add(obj)
                db.commit()
                record["id"] = obj.id
            except Exception as exc:
                logger.error(f"[Consumer] DB save alert error: {exc}")
                db.rollback()
            finally:
                db.close()
        else:
            with _mem_lock:
                record["id"] = len(_mem_alerts) + 1
                _mem_alerts.append(record)
        return record

    @staticmethod
    def _build_description(raw: Dict, result: Dict) -> str:
        parts = [
            f"Anomaly score: {result['anomaly_score']:.3f}",
            f"Severity: {result['severity']}",
        ]
        if result.get("affected_vitals"):
            parts.append("Abnormal: " + ", ".join(result["affected_vitals"]))
        if raw.get("scenario"):
            parts.append(f"Scenario: {raw['scenario']}")
        return ". ".join(parts) + "."

    # ── Run Loop ─────────────────────────────────────────────────────────────

    def run_forever(self) -> None:
        logger.info("[Consumer] Starting consumption loop …")
        while not self._stop.is_set():
            if self._use_kafka:
                try:
                    for msg in self._kafka_consumer:
                        if self._stop.is_set():
                            break
                        self._process(msg.value)
                except Exception as exc:
                    logger.error(f"[Consumer] Kafka error: {exc}")
                    time.sleep(1)
            else:
                messages = bus_receive_all()
                for msg in messages:
                    if self._stop.is_set():
                        break
                    self._process(msg)
                if not messages:
                    time.sleep(0.1)

    def start_background(self) -> threading.Thread:
        t = threading.Thread(target=self.run_forever, daemon=True, name="consumer")
        t.start()
        return t

    def stop(self) -> None:
        self._stop.set()
        if self._kafka_consumer:
            self._kafka_consumer.close()

    @property
    def readings_count(self) -> int:
        return self._readings_count

    @property
    def alerts_count(self) -> int:
        return self._alerts_count
