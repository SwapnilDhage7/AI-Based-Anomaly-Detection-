# 🫀 MediWatch — AI-Driven Healthcare Anomaly Detection System

Real-time patient vital-sign monitoring platform powered by an ensemble of
**Autoencoder Neural Network** and **Isolation Forest** anomaly detectors,
streamed via Apache Kafka and visualised on a live Flask + SocketIO dashboard.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                        DATA INGESTION LAYER                         │
│                                                                     │
│  Patient Monitors  →  VitalSignsProducer  →  Apache Kafka Topic    │
│  (simulated /                (kafka_producer.py)    patient_vitals  │
│   real devices)                                                     │
└─────────────────────────────────────┬───────────────────────────────┘
                                      │
                                      ▼
┌─────────────────────────────────────────────────────────────────────┐
│                     ANOMALY DETECTION LAYER                         │
│                                                                     │
│  VitalSignsConsumer  →  StandardScaler  →  Ensemble Detector       │
│  (kafka_consumer.py)                                                │
│                          ┌────────────────────────────┐            │
│                          │  Autoencoder NN  (55 %)    │            │
│                          │  Reconstruction Error       │  → Score  │
│                          ├────────────────────────────┤  → Severity│
│                          │  Isolation Forest (45 %)   │  → Vitals  │
│                          │  Outlier Score              │            │
│                          └────────────────────────────┘            │
└─────────────────────────────────────┬───────────────────────────────┘
                                      │
                          ┌───────────┴──────────┐
                          ▼                      ▼
┌────────────────────┐  ┌──────────────────────────────────────────┐
│  PostgreSQL DB     │  │           PRESENTATION LAYER             │
│                    │  │                                          │
│  patient_vitals    │  │  Flask + SocketIO  →  Dashboard UI      │
│  anomaly_alerts    │  │  REST API /api/*   →  External systems  │
│  system_metrics    │  │  Email Alerts      →  Admins (HIGH)     │
└────────────────────┘  └──────────────────────────────────────────┘
```

---

## Project Structure

```
healthcare_anomaly/
├── app.py                  # Flask + SocketIO server
├── config.py               # Centralised configuration
├── database.py             # SQLAlchemy models (PatientVital, AnomalyAlert)
├── kafka_producer.py       # Simulates patient vital-sign streams
├── kafka_consumer.py       # Processes vitals, runs detection, stores results
├── train_models.py         # CLI: train + evaluate ML models
├── requirements.txt
├── Dockerfile
├── docker-compose.yml      # Full stack: Postgres + Kafka + App
├── .env.example
├── models/
│   ├── anomaly_detector.py # AnomalyDetector class (Autoencoder + IsoForest)
│   └── saved/              # Persisted model weights (auto-created)
├── templates/
│   └── dashboard.html      # Interactive real-time dashboard
└── utils/
    └── alert_manager.py    # HTML email alert dispatch
```

---

## Quick Start

### Option A — Docker (recommended, includes Kafka + Postgres)

```bash
git clone <repo>
cd healthcare_anomaly

cp .env.example .env          # edit if needed

docker-compose up --build
```

Open **http://localhost:5000** — the dashboard auto-connects and starts streaming.

---

### Option B — Local (no Kafka / Postgres required)

The system falls back to an **in-process message bus** and **in-memory storage**
automatically when Kafka / PostgreSQL are unavailable.

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. (Optional) pre-train models
python train_models.py --eval

# 3. Start the app
python app.py
```

Open **http://localhost:5000**

---

### Option C — With real Kafka + Postgres

```bash
# Start Kafka (or use the docker-compose services individually)
docker-compose up postgres kafka -d

# Set up .env
cp .env.example .env

# Train models
python train_models.py

# Run app
python app.py

# (separate terminal) Run producer
python kafka_producer.py
```

---

## Configuration

All settings live in `config.py` and are overridable via environment variables
or a `.env` file.

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | `postgresql://...` | PostgreSQL connection string |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker(s) |
| `SMTP_USER` | _(empty)_ | Gmail / SMTP address for alert emails |
| `SMTP_PASSWORD` | _(empty)_ | App password |
| `ALERT_RECIPIENTS` | `admin@hospital.com` | Comma-separated email list |
| `FLASK_PORT` | `5000` | Dashboard port |
| `SIMULATION_PATIENTS` | `10` | Number of simulated patients |
| `ANOMALY_INJECT_RATE` | `0.15` | Fraction of readings that are anomalous |

---

## REST API

| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/vitals` | Recent vital-sign readings |
| GET | `/api/alerts` | Recent anomaly alerts |
| GET | `/api/stats` | Aggregate statistics |
| GET | `/api/patients` | Active patient list |
| POST | `/api/alerts/<id>/acknowledge` | Acknowledge an alert |
| GET | `/api/health` | System health check |

Query params: `limit`, `patient_id`, `severity`

---

## ML Models

### Autoencoder Neural Network
- Architecture: `6 → 32 → 16 → 8 → 4 → 8 → 16 → 32 → 6`
- Trained exclusively on **normal** vital signs
- Anomaly score = mean squared reconstruction error (normalised)
- Weight in ensemble: **55 %**

### Isolation Forest
- 200 estimators, contamination = 10 %
- Anomaly score = negated `score_samples`, normalised to [0, 1]
- Weight in ensemble: **45 %**

### Severity Thresholds
| Level | Ensemble Score |
|---|---|
| NORMAL | < 0.35 |
| LOW    | 0.35 – 0.60 |
| MEDIUM | 0.60 – 0.80 |
| HIGH   | ≥ 0.80 |

---

## Monitored Vital Signs & Normal Ranges

| Vital | Normal Range | Unit |
|---|---|---|
| Heart Rate | 60 – 100 | bpm |
| SpO₂ | 95 – 100 | % |
| Temperature | 36.1 – 37.2 | °C |
| Systolic BP | 90 – 140 | mmHg |
| Diastolic BP | 60 – 90 | mmHg |
| Respiratory Rate | 12 – 20 | breaths/min |

---

## Email Alerts

HIGH-severity anomalies trigger an automated HTML email with:
- Patient ID and timestamp
- Severity badge
- Full vital-sign snapshot
- Anomaly score bar
- Affected vitals list

To enable, set `SMTP_USER`, `SMTP_PASSWORD`, and `ALERT_RECIPIENTS` in `.env`.
Gmail users: create an [App Password](https://myaccount.google.com/apppasswords).

---

## License

MIT — for educational and research purposes.
