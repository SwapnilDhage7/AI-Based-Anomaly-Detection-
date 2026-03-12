# kafka_producer.py — Simulates real-time patient vital-sign data streams

from __future__ import annotations

import json
import logging
import random
import time
import uuid
from datetime import datetime
from typing import Dict

logger = logging.getLogger(__name__)

# ── try real Kafka, fall back to in-process queue ───────────────────────────
try:
    from kafka import KafkaProducer as _KafkaProducer
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False

from config import (
    ANOMALY_INJECT_RATE,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_VITALS_TOPIC,
    SIMULATION_INTERVAL_SEC,
    SIMULATION_PATIENTS,
    VITAL_RANGES,
)


# ─── In-process fallback bus (used when Kafka is not running) ─────────────────
_in_process_bus: list = []          # shared ring-buffer


def _bus_send(msg: dict) -> None:
    _in_process_bus.append(msg)
    if len(_in_process_bus) > 500:   # keep memory bounded
        _in_process_bus.pop(0)


def bus_receive_all() -> list:
    """Drain all pending messages from the in-process bus."""
    msgs, _in_process_bus[:] = _in_process_bus[:], []
    return msgs


# ─── Vital-sign generators ────────────────────────────────────────────────────

def _normal_vitals(patient_id: str) -> Dict:
    """Generate a plausible set of normal vital signs."""
    rng = random.Random()
    return {
        "patient_id":       patient_id,
        "timestamp":        datetime.utcnow().isoformat(),
        "heart_rate":       rng.gauss(75, 8),
        "spo2":             rng.gauss(98.0, 0.8),
        "temperature":      rng.gauss(36.6, 0.2),
        "systolic_bp":      rng.gauss(115, 10),
        "diastolic_bp":     rng.gauss(75, 7),
        "respiratory_rate": rng.gauss(16, 1.5),
    }


def _anomalous_vitals(patient_id: str) -> Dict:
    """Inject physiologically plausible anomalies."""
    vitals = _normal_vitals(patient_id)
    scenario = random.choice([
        "tachycardia", "bradycardia", "hypoxia",
        "hypertensive_crisis", "hypotension",
        "fever", "hypothermia", "tachypnea",
    ])
    if scenario == "tachycardia":
        vitals["heart_rate"] = random.uniform(130, 180)
    elif scenario == "bradycardia":
        vitals["heart_rate"] = random.uniform(30, 50)
    elif scenario == "hypoxia":
        vitals["spo2"] = random.uniform(80, 92)
        vitals["respiratory_rate"] = random.uniform(24, 35)
    elif scenario == "hypertensive_crisis":
        vitals["systolic_bp"] = random.uniform(175, 220)
        vitals["diastolic_bp"] = random.uniform(105, 140)
    elif scenario == "hypotension":
        vitals["systolic_bp"] = random.uniform(60, 85)
        vitals["diastolic_bp"] = random.uniform(40, 55)
    elif scenario == "fever":
        vitals["temperature"] = random.uniform(38.5, 41.5)
        vitals["heart_rate"]  = random.uniform(95, 120)
    elif scenario == "hypothermia":
        vitals["temperature"] = random.uniform(32.0, 35.5)
    elif scenario == "tachypnea":
        vitals["respiratory_rate"] = random.uniform(26, 40)
    vitals["scenario"] = scenario
    return vitals


def _clamp_vitals(v: Dict) -> Dict:
    """Ensure all values are within physically possible bounds."""
    bounds = {
        "heart_rate":       (20, 250),
        "spo2":             (50, 100),
        "temperature":      (28, 43),
        "systolic_bp":      (50, 250),
        "diastolic_bp":     (30, 150),
        "respiratory_rate": (4, 60),
    }
    for key, (lo, hi) in bounds.items():
        if key in v:
            v[key] = round(max(lo, min(hi, v[key])), 2)
    return v


# ─── Producer ────────────────────────────────────────────────────────────────

class VitalSignsProducer:
    """
    Produces patient vital-sign messages.
    Tries Kafka first; falls back to an in-process bus transparently.
    """

    def __init__(self):
        self._producer = None
        self._use_kafka = False
        self._patient_ids = [f"P{str(i).zfill(3)}" for i in range(1, SIMULATION_PATIENTS + 1)]

        if KAFKA_AVAILABLE:
            try:
                self._producer = _KafkaProducer(
                    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                    acks="all",
                    retries=3,
                    request_timeout_ms=5000,
                )
                self._use_kafka = True
                logger.info("[Producer] Connected to Kafka.")
            except Exception as exc:
                logger.warning(f"[Producer] Kafka unavailable ({exc}); using in-process bus.")

    def _send(self, vitals: Dict) -> None:
        if self._use_kafka:
            self._producer.send(KAFKA_VITALS_TOPIC, value=vitals)
        else:
            _bus_send(vitals)

    def _generate_reading(self, patient_id: str) -> Dict:
        if random.random() < ANOMALY_INJECT_RATE:
            return _clamp_vitals(_anomalous_vitals(patient_id))
        return _clamp_vitals(_normal_vitals(patient_id))

    def run_forever(self, stop_event=None) -> None:
        """
        Continuously emit readings for all simulated patients.
        Pass a threading.Event as stop_event to allow graceful shutdown.
        """
        logger.info(
            f"[Producer] Streaming {SIMULATION_PATIENTS} patients "
            f"every {SIMULATION_INTERVAL_SEC}s …"
        )
        while True:
            if stop_event and stop_event.is_set():
                break
            for pid in self._patient_ids:
                reading = self._generate_reading(pid)
                self._send(reading)
            time.sleep(SIMULATION_INTERVAL_SEC)

    def send_single(self, patient_id: str, vitals: Dict | None = None) -> Dict:
        """Emit one reading (optionally with provided vitals)."""
        if vitals is None:
            vitals = self._generate_reading(patient_id)
        vitals.setdefault("patient_id", patient_id)
        vitals.setdefault("timestamp", datetime.utcnow().isoformat())
        self._send(vitals)
        return vitals

    def close(self) -> None:
        if self._producer:
            self._producer.flush()
            self._producer.close()


# ─── CLI entry-point ─────────────────────────────────────────────────────────

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    producer = VitalSignsProducer()
    try:
        producer.run_forever()
    except KeyboardInterrupt:
        producer.close()
        print("Producer stopped.")
