# database.py — SQLAlchemy models and DB initialisation

from __future__ import annotations

import datetime
from typing import Optional

from sqlalchemy import (
    Boolean, Column, DateTime, Float, Integer,
    String, Text, create_engine, text,
)
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from config import DATABASE_URL


# ─── Engine & Session ────────────────────────────────────────────────────────

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    pool_size=10,
    max_overflow=20,
    echo=False,
)
SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False)


# ─── Base ────────────────────────────────────────────────────────────────────

class Base(DeclarativeBase):
    pass


# ─── Models ──────────────────────────────────────────────────────────────────

class PatientVital(Base):
    """Raw vital-sign readings ingested from Kafka."""
    __tablename__ = "patient_vitals"

    id               = Column(Integer, primary_key=True, index=True)
    patient_id       = Column(String(50), nullable=False, index=True)
    timestamp        = Column(DateTime, default=datetime.datetime.utcnow, index=True)
    heart_rate       = Column(Float, nullable=False)
    spo2             = Column(Float, nullable=False)
    temperature      = Column(Float, nullable=False)
    systolic_bp      = Column(Float, nullable=False)
    diastolic_bp     = Column(Float, nullable=False)
    respiratory_rate = Column(Float, nullable=False)

    def to_dict(self) -> dict:
        return {
            "id":               self.id,
            "patient_id":       self.patient_id,
            "timestamp":        self.timestamp.isoformat(),
            "heart_rate":       self.heart_rate,
            "spo2":             self.spo2,
            "temperature":      self.temperature,
            "systolic_bp":      self.systolic_bp,
            "diastolic_bp":     self.diastolic_bp,
            "respiratory_rate": self.respiratory_rate,
        }


class AnomalyAlert(Base):
    """Detected anomalies with severity classification."""
    __tablename__ = "anomaly_alerts"

    id                   = Column(Integer, primary_key=True, index=True)
    patient_id           = Column(String(50), nullable=False, index=True)
    timestamp            = Column(DateTime, default=datetime.datetime.utcnow, index=True)
    severity             = Column(String(10), nullable=False)   # LOW / MEDIUM / HIGH
    anomaly_score        = Column(Float, nullable=False)
    autoencoder_score    = Column(Float, nullable=True)
    isolation_score      = Column(Float, nullable=True)
    heart_rate           = Column(Float)
    spo2                 = Column(Float)
    temperature          = Column(Float)
    systolic_bp          = Column(Float)
    diastolic_bp         = Column(Float)
    respiratory_rate     = Column(Float)
    description          = Column(Text)
    affected_vitals      = Column(String(255))
    email_sent           = Column(Boolean, default=False)
    acknowledged         = Column(Boolean, default=False)

    def to_dict(self) -> dict:
        return {
            "id":                self.id,
            "patient_id":        self.patient_id,
            "timestamp":         self.timestamp.isoformat(),
            "severity":          self.severity,
            "anomaly_score":     round(self.anomaly_score, 4),
            "autoencoder_score": round(self.autoencoder_score or 0, 4),
            "isolation_score":   round(self.isolation_score or 0, 4),
            "heart_rate":        self.heart_rate,
            "spo2":              self.spo2,
            "temperature":       self.temperature,
            "systolic_bp":       self.systolic_bp,
            "diastolic_bp":      self.diastolic_bp,
            "respiratory_rate":  self.respiratory_rate,
            "description":       self.description,
            "affected_vitals":   self.affected_vitals,
            "email_sent":        self.email_sent,
            "acknowledged":      self.acknowledged,
        }


class SystemMetric(Base):
    """Periodic system-level performance snapshots."""
    __tablename__ = "system_metrics"

    id              = Column(Integer, primary_key=True, index=True)
    timestamp       = Column(DateTime, default=datetime.datetime.utcnow)
    total_readings  = Column(Integer, default=0)
    total_anomalies = Column(Integer, default=0)
    high_alerts     = Column(Integer, default=0)
    medium_alerts   = Column(Integer, default=0)
    low_alerts      = Column(Integer, default=0)
    avg_anomaly_score = Column(Float, default=0.0)
    active_patients = Column(Integer, default=0)


# ─── Helpers ─────────────────────────────────────────────────────────────────

def get_db() -> Session:
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def init_db() -> None:
    """Create all tables (safe to call multiple times)."""
    try:
        Base.metadata.create_all(bind=engine)
        print("[DB] Tables created / verified.")
    except Exception as exc:
        print(f"[DB] Warning — could not connect to PostgreSQL: {exc}")
        print("[DB] Running in demo mode (in-memory storage).")


def db_health_check() -> bool:
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return True
    except Exception:
        return False
