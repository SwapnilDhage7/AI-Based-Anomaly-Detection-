FROM python:3.11-slim

WORKDIR /app

# System deps
RUN apt-get update && apt-get install -y --no-install-recommends \
      gcc libpq-dev curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# Pre-train models at build time (faster first startup)
RUN python train_models.py --samples 3000 || true

EXPOSE 5000

CMD ["python", "-c", \
     "from database import init_db; init_db(); \
      import app as _a; \
      _a.socketio.run(_a.app, host='0.0.0.0', port=5000, debug=False, use_reloader=False)"]
