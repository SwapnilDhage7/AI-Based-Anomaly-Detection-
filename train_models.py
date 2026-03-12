#!/usr/bin/env python3
# train_models.py — Train and evaluate the anomaly detection models

import argparse
import logging
import os
import sys
import time

import numpy as np

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def generate_evaluation_data(n_normal=800, n_anomaly=200):
    """Return (X, y) arrays for evaluation — 0=normal, 1=anomaly."""
    rng = np.random.default_rng(0)
    normal = np.column_stack([
        rng.normal(75,  8,   n_normal).clip(50, 120),
        rng.normal(98,  0.8, n_normal).clip(90, 100),
        rng.normal(36.6, 0.2, n_normal).clip(35, 38),
        rng.normal(115, 10,  n_normal).clip(80, 150),
        rng.normal(75,  7,   n_normal).clip(50, 105),
        rng.normal(16,  1.5, n_normal).clip(8, 25),
    ])
    # Anomalies — mix of out-of-range scenarios
    anomaly = np.column_stack([
        rng.choice(
            [rng.uniform(140, 200, n_anomaly), rng.uniform(20, 50, n_anomaly)],
        )[0],
        rng.uniform(80, 93, n_anomaly),
        rng.uniform(38.5, 42, n_anomaly),
        rng.uniform(170, 230, n_anomaly),
        rng.uniform(105, 140, n_anomaly),
        rng.uniform(25, 40, n_anomaly),
    ])
    X = np.vstack([normal, anomaly])
    y = np.array([0] * n_normal + [1] * n_anomaly)
    return X, y


def evaluate(detector, X, y):
    from sklearn.metrics import (
        classification_report, confusion_matrix, roc_auc_score,
    )
    preds, scores = [], []
    for i in range(len(X)):
        vitals = {
            "heart_rate":       X[i, 0],
            "spo2":             X[i, 1],
            "temperature":      X[i, 2],
            "systolic_bp":      X[i, 3],
            "diastolic_bp":     X[i, 4],
            "respiratory_rate": X[i, 5],
        }
        result = detector.predict(vitals)
        preds.append(1 if result["is_anomaly"] else 0)
        scores.append(result["anomaly_score"])

    preds  = np.array(preds)
    scores = np.array(scores)
    auc    = roc_auc_score(y, scores)

    print("\n" + "═" * 52)
    print("  MODEL EVALUATION RESULTS")
    print("═" * 52)
    print(f"\n  ROC-AUC score : {auc:.4f}")
    print("\n  Classification Report:")
    print(classification_report(y, preds, target_names=["Normal", "Anomaly"], digits=3))
    cm = confusion_matrix(y, preds)
    print(f"  Confusion Matrix:\n  TN={cm[0,0]}  FP={cm[0,1]}\n  FN={cm[1,0]}  TP={cm[1,1]}")
    print("═" * 52 + "\n")
    return auc


def main():
    parser = argparse.ArgumentParser(description="Train healthcare anomaly detection models")
    parser.add_argument("--eval",   action="store_true", help="Run evaluation after training")
    parser.add_argument("--force",  action="store_true", help="Force retrain even if saved model exists")
    parser.add_argument("--samples",type=int, default=5000, help="Training sample count (default 5000)")
    args = parser.parse_args()

    sys.path.insert(0, os.path.dirname(__file__))
    from config import MODEL_DIR
    from models.anomaly_detector import AnomalyDetector, _generate_training_data

    detector = AnomalyDetector()

    if not args.force and detector.load(MODEL_DIR):
        logger.info("Loaded existing models from disk.")
    else:
        logger.info(f"Training on {args.samples} synthetic samples …")
        X_train = _generate_training_data(args.samples)
        t0 = time.time()
        detector.train(X_train)
        elapsed = time.time() - t0
        logger.info(f"Training complete in {elapsed:.1f}s")
        detector.save(MODEL_DIR)

    if args.eval:
        logger.info("Evaluating models …")
        X_eval, y_eval = generate_evaluation_data()
        auc = evaluate(detector, X_eval, y_eval)
        if auc < 0.75:
            logger.warning(f"AUC {auc:.3f} is below 0.75 — consider retraining with --force --samples 10000")

    print("Done ✓")


if __name__ == "__main__":
    main()
