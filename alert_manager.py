# utils/alert_manager.py — Email alert dispatch

from __future__ import annotations

import logging
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Dict

from config import (
    ALERT_RECIPIENTS,
    SMTP_HOST,
    SMTP_PASSWORD,
    SMTP_PORT,
    SMTP_USER,
)

logger = logging.getLogger(__name__)


_EMAIL_TEMPLATE = """
<!DOCTYPE html>
<html>
<head>
  <style>
    body {{ font-family: 'Segoe UI', Arial, sans-serif; background: #f4f6f9; margin: 0; padding: 20px; }}
    .container {{ max-width: 600px; margin: 0 auto; background: white; border-radius: 12px;
                  box-shadow: 0 4px 20px rgba(0,0,0,.1); overflow: hidden; }}
    .header {{ background: {header_color}; padding: 24px 32px; }}
    .header h1 {{ color: white; margin: 0; font-size: 22px; }}
    .header p  {{ color: rgba(255,255,255,.85); margin: 6px 0 0; font-size: 14px; }}
    .body  {{ padding: 32px; }}
    .badge {{ display: inline-block; padding: 4px 12px; border-radius: 20px;
               background: {badge_bg}; color: {badge_fg}; font-weight: 700;
               font-size: 13px; letter-spacing: .5px; }}
    .vitals-grid {{ display: grid; grid-template-columns: 1fr 1fr; gap: 12px; margin: 20px 0; }}
    .vital-card  {{ background: #f8fafc; border-radius: 8px; padding: 12px 16px; border-left: 4px solid {accent}; }}
    .vital-label {{ font-size: 11px; color: #64748b; text-transform: uppercase; letter-spacing: .5px; }}
    .vital-value {{ font-size: 20px; font-weight: 700; color: #1e293b; margin-top: 2px; }}
    .vital-unit  {{ font-size: 11px; color: #94a3b8; }}
    .score-bar   {{ background: #e2e8f0; border-radius: 999px; height: 8px; margin: 8px 0; }}
    .score-fill  {{ height: 100%; border-radius: 999px; background: {accent}; width: {score_pct}%; }}
    .footer      {{ background: #f8fafc; padding: 16px 32px; font-size: 12px; color: #94a3b8;
                    border-top: 1px solid #e2e8f0; }}
  </style>
</head>
<body>
  <div class="container">
    <div class="header">
      <h1>⚠ Healthcare Anomaly Alert</h1>
      <p>Automated notification from the Patient Monitoring System</p>
    </div>
    <div class="body">
      <p><strong>Patient ID:</strong> {patient_id} &nbsp;&nbsp;
         <strong>Time:</strong> {timestamp}</p>
      <p>Severity: <span class="badge">{severity}</span></p>

      <p style="color:#64748b;font-size:13px;">{description}</p>

      <div class="vitals-grid">
        <div class="vital-card">
          <div class="vital-label">Heart Rate</div>
          <div class="vital-value">{heart_rate} <span class="vital-unit">bpm</span></div>
        </div>
        <div class="vital-card">
          <div class="vital-label">SpO₂</div>
          <div class="vital-value">{spo2} <span class="vital-unit">%</span></div>
        </div>
        <div class="vital-card">
          <div class="vital-label">Temperature</div>
          <div class="vital-value">{temperature} <span class="vital-unit">°C</span></div>
        </div>
        <div class="vital-card">
          <div class="vital-label">Blood Pressure</div>
          <div class="vital-value">{systolic_bp}/{diastolic_bp} <span class="vital-unit">mmHg</span></div>
        </div>
        <div class="vital-card">
          <div class="vital-label">Respiratory Rate</div>
          <div class="vital-value">{respiratory_rate} <span class="vital-unit">br/min</span></div>
        </div>
      </div>

      <p style="margin-bottom:4px;font-size:13px;color:#64748b;">
        Anomaly Score: <strong>{anomaly_score}</strong>
      </p>
      <div class="score-bar"><div class="score-fill"></div></div>

      <p style="font-size:13px;color:#ef4444;margin-top:20px;">
        <strong>Action required:</strong> Please review this patient immediately and take
        appropriate clinical action.
      </p>
    </div>
    <div class="footer">
      This is an automated alert from the AI-Driven Healthcare Anomaly Detection System.
      Do not reply to this email.
    </div>
  </div>
</body>
</html>
"""

_SEVERITY_STYLES = {
    "HIGH":   {"header_color": "#dc2626", "badge_bg": "#fef2f2", "badge_fg": "#dc2626", "accent": "#dc2626"},
    "MEDIUM": {"header_color": "#d97706", "badge_bg": "#fffbeb", "badge_fg": "#d97706", "accent": "#d97706"},
    "LOW":    {"header_color": "#2563eb", "badge_bg": "#eff6ff", "badge_fg": "#2563eb", "accent": "#2563eb"},
}


class AlertManager:
    """Handles email dispatch for anomaly alerts."""

    def __init__(self):
        self._email_enabled = bool(SMTP_USER and SMTP_PASSWORD)
        if not self._email_enabled:
            logger.info("[AlertManager] Email credentials not configured – alerts logged only.")

    def send_email_alert(self, alert: Dict) -> bool:
        if not self._email_enabled:
            logger.info(
                f"[AlertManager] [MOCK EMAIL] {alert['severity']} alert for "
                f"{alert['patient_id']} — score={alert['anomaly_score']:.3f}"
            )
            return False

        severity = alert.get("severity", "HIGH")
        styles   = _SEVERITY_STYLES.get(severity, _SEVERITY_STYLES["HIGH"])
        score    = float(alert.get("anomaly_score", 0))

        html_body = _EMAIL_TEMPLATE.format(
            patient_id      = alert.get("patient_id"),
            timestamp       = alert.get("timestamp"),
            severity        = severity,
            description     = alert.get("description", ""),
            heart_rate      = round(alert.get("heart_rate") or 0, 1),
            spo2            = round(alert.get("spo2") or 0, 1),
            temperature     = round(alert.get("temperature") or 0, 1),
            systolic_bp     = round(alert.get("systolic_bp") or 0, 1),
            diastolic_bp    = round(alert.get("diastolic_bp") or 0, 1),
            respiratory_rate= round(alert.get("respiratory_rate") or 0, 1),
            anomaly_score   = f"{score:.3f}",
            score_pct       = int(score * 100),
            **styles,
        )

        subject = (
            f"[{severity}] Patient Anomaly Alert — "
            f"{alert.get('patient_id')} "
            f"(Score: {score:.2f})"
        )

        try:
            msg = MIMEMultipart("alternative")
            msg["Subject"] = subject
            msg["From"]    = SMTP_USER
            msg["To"]      = ", ".join(ALERT_RECIPIENTS)
            msg.attach(MIMEText(html_body, "html"))

            with smtplib.SMTP(SMTP_HOST, SMTP_PORT) as server:
                server.ehlo()
                server.starttls()
                server.login(SMTP_USER, SMTP_PASSWORD)
                server.sendmail(SMTP_USER, ALERT_RECIPIENTS, msg.as_string())

            logger.info(
                f"[AlertManager] Email sent for {severity} alert — "
                f"patient={alert.get('patient_id')}"
            )
            return True

        except Exception as exc:
            logger.error(f"[AlertManager] Email send failed: {exc}")
            return False
