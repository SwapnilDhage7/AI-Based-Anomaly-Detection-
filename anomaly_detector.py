# models/anomaly_detector.py — Autoencoder + Isolation Forest ensemble

from __future__ import annotations

import os
import pickle
import logging
from typing import Dict, Tuple

import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler

logger = logging.getLogger(__name__)

# ── optional TensorFlow import ───────────────────────────────────────────────
try:
    os.environ.setdefault("TF_CPP_MIN_LOG_LEVEL", "3")
    import tensorflow as tf
    from tensorflow import keras
    from tensorflow.keras import layers
    TF_AVAILABLE = True
except ImportError:
    TF_AVAILABLE = False
    logger.warning("TensorFlow not available – using Isolation Forest only.")

FEATURE_COLS = [
    "heart_rate", "spo2", "temperature",
    "systolic_bp", "diastolic_bp", "respiratory_rate",
]
N_FEATURES = len(FEATURE_COLS)


# ─── Autoencoder ─────────────────────────────────────────────────────────────

def _build_autoencoder(input_dim: int = N_FEATURES) -> "keras.Model":
    inp = keras.Input(shape=(input_dim,))
    # Encoder
    x = layers.Dense(32, activation="relu")(inp)
    x = layers.BatchNormalization()(x)
    x = layers.Dropout(0.1)(x)
    x = layers.Dense(16, activation="relu")(x)
    x = layers.Dense(8, activation="relu")(x)
    encoded = layers.Dense(4, activation="relu", name="bottleneck")(x)
    # Decoder
    x = layers.Dense(8, activation="relu")(encoded)
    x = layers.Dense(16, activation="relu")(x)
    x = layers.Dense(32, activation="relu")(x)
    decoded = layers.Dense(input_dim, activation="linear")(x)

    model = keras.Model(inp, decoded, name="autoencoder")
    model.compile(optimizer=keras.optimizers.Adam(1e-3), loss="mse")
    return model


# ─── Synthetic Training Data ─────────────────────────────────────────────────

def _generate_training_data(n: int = 5000) -> np.ndarray:
    """Synthetic normal vitals for initial training."""
    rng = np.random.default_rng(42)
    return np.column_stack([
        rng.normal(75,  10,  n).clip(50, 120),   # heart_rate
        rng.normal(98,  1.0, n).clip(90, 100),   # spo2
        rng.normal(36.6, 0.3, n).clip(35, 38.5), # temperature
        rng.normal(115, 12,  n).clip(80, 160),   # systolic_bp
        rng.normal(75,  8,   n).clip(50, 110),   # diastolic_bp
        rng.normal(16,  2,   n).clip(8, 30),     # respiratory_rate
    ])


# ─── Main Detector Class ─────────────────────────────────────────────────────

class AnomalyDetector:
    """
    Ensemble anomaly detector combining:
    - Autoencoder reconstruction error (if TF available)
    - Isolation Forest outlier score
    """

    def __init__(self):
        self.scaler: StandardScaler = StandardScaler()
        self.iso_forest: IsolationForest = IsolationForest(
            n_estimators=200,
            contamination=0.10,
            random_state=42,
            n_jobs=-1,
        )
        self.autoencoder = None
        self.ae_threshold: float = 0.05
        self.is_trained: bool = False
        self._ae_weight   = 0.55 if TF_AVAILABLE else 0.0
        self._iso_weight  = 0.45 if TF_AVAILABLE else 1.0

    # ── Training ─────────────────────────────────────────────────────────────

    def train(self, X: np.ndarray | None = None) -> None:
        if X is None:
            X = _generate_training_data()

        logger.info(f"[Model] Training on {len(X)} samples …")
        X_scaled = self.scaler.fit_transform(X)

        # Isolation Forest
        self.iso_forest.fit(X_scaled)
        logger.info("[Model] Isolation Forest trained.")

        # Autoencoder
        if TF_AVAILABLE:
            self.autoencoder = _build_autoencoder(X.shape[1])
            cb = [
                keras.callbacks.EarlyStopping(
                    patience=5, restore_best_weights=True, verbose=0
                ),
                keras.callbacks.ReduceLROnPlateau(
                    factor=0.5, patience=3, verbose=0
                ),
            ]
            self.autoencoder.fit(
                X_scaled, X_scaled,
                epochs=50,
                batch_size=64,
                validation_split=0.15,
                callbacks=cb,
                verbose=0,
            )
            recon = self.autoencoder.predict(X_scaled, verbose=0)
            errors = np.mean(np.square(X_scaled - recon), axis=1)
            self.ae_threshold = float(np.percentile(errors, 92))
            logger.info(f"[Model] Autoencoder trained. AE threshold={self.ae_threshold:.4f}")

        self.is_trained = True
        logger.info("[Model] Ensemble training complete.")

    # ── Scoring ──────────────────────────────────────────────────────────────

    def predict(self, vitals: Dict[str, float]) -> Dict:
        """
        Returns:
            anomaly_score   : float [0, 1]  (higher = more anomalous)
            autoencoder_score
            isolation_score
            is_anomaly      : bool
            severity        : str  LOW | MEDIUM | HIGH | NORMAL
            affected_vitals : list[str]
        """
        x = np.array([[vitals[c] for c in FEATURE_COLS]])

        if not self.is_trained:
            self.train()

        x_scaled = self.scaler.transform(x)

        # Isolation Forest score  →  [0, 1]  (higher = more anomalous)
        raw_iso = -self.iso_forest.score_samples(x_scaled)[0]   # negated for intuition
        iso_min, iso_max = -0.8, 0.2
        iso_score = float(np.clip((raw_iso - iso_min) / (iso_max - iso_min), 0, 1))

        # Autoencoder reconstruction score  →  [0, 1]
        ae_score = 0.0
        if TF_AVAILABLE and self.autoencoder is not None:
            recon = self.autoencoder.predict(x_scaled, verbose=0)
            err = float(np.mean(np.square(x_scaled - recon)))
            ae_score = float(np.clip(err / (self.ae_threshold * 2), 0, 1))

        # Ensemble
        ensemble = (
            self._ae_weight  * ae_score +
            self._iso_weight * iso_score
        )
        ensemble = float(np.clip(ensemble, 0, 1))

        # Severity
        from config import (
            ANOMALY_THRESHOLD_HIGH, ANOMALY_THRESHOLD_LOW,
            ANOMALY_THRESHOLD_MEDIUM, VITAL_RANGES,
        )
        if ensemble >= ANOMALY_THRESHOLD_HIGH:
            severity = "HIGH"
        elif ensemble >= ANOMALY_THRESHOLD_MEDIUM:
            severity = "MEDIUM"
        elif ensemble >= ANOMALY_THRESHOLD_LOW:
            severity = "LOW"
        else:
            severity = "NORMAL"

        # Identify which vitals are out-of-range
        affected = []
        for vital, rng in VITAL_RANGES.items():
            val = vitals.get(vital)
            if val is not None and (val < rng["min"] or val > rng["max"]):
                affected.append(vital)

        return {
            "anomaly_score":     ensemble,
            "autoencoder_score": ae_score,
            "isolation_score":   iso_score,
            "is_anomaly":        severity != "NORMAL",
            "severity":          severity,
            "affected_vitals":   affected,
        }

    # ── Persistence ──────────────────────────────────────────────────────────

    def save(self, model_dir: str) -> None:
        os.makedirs(model_dir, exist_ok=True)
        with open(os.path.join(model_dir, "isolation_forest.pkl"), "wb") as f:
            pickle.dump(self.iso_forest, f)
        with open(os.path.join(model_dir, "scaler.pkl"), "wb") as f:
            pickle.dump(self.scaler, f)
        if TF_AVAILABLE and self.autoencoder:
            self.autoencoder.save(os.path.join(model_dir, "autoencoder.keras"))
        with open(os.path.join(model_dir, "meta.pkl"), "wb") as f:
            pickle.dump({"ae_threshold": self.ae_threshold, "is_trained": True}, f)
        logger.info(f"[Model] Saved to {model_dir}")

    def load(self, model_dir: str) -> bool:
        try:
            with open(os.path.join(model_dir, "isolation_forest.pkl"), "rb") as f:
                self.iso_forest = pickle.load(f)
            with open(os.path.join(model_dir, "scaler.pkl"), "rb") as f:
                self.scaler = pickle.load(f)
            if TF_AVAILABLE:
                ae_path = os.path.join(model_dir, "autoencoder.keras")
                if os.path.exists(ae_path):
                    self.autoencoder = keras.models.load_model(ae_path)
            meta_path = os.path.join(model_dir, "meta.pkl")
            if os.path.exists(meta_path):
                with open(meta_path, "rb") as f:
                    meta = pickle.load(f)
                self.ae_threshold = meta.get("ae_threshold", 0.05)
                self.is_trained   = meta.get("is_trained", True)
            else:
                self.is_trained = True
            logger.info("[Model] Loaded from disk.")
            return True
        except Exception as exc:
            logger.warning(f"[Model] Could not load saved model: {exc}")
            return False
