"""
Anomaly detection and alert dispatch.

``AlertManager`` checks real-time metrics against configurable thresholds
and optionally forwards alerts to Slack.
"""

import logging
import os
from datetime import datetime, timezone

import httpx

logger = logging.getLogger(__name__)


class AlertManager:
    """Evaluate metric thresholds and emit alerts."""

    def __init__(self) -> None:
        self.slack_webhook: str | None = os.getenv("SLACK_WEBHOOK_URL")
        self.alert_history: list[dict] = []

    def check_revenue_anomaly(
        self, current_revenue: float, expected_revenue: float = 100.0
    ) -> bool:
        """Alert when revenue drops below *expected_revenue*."""
        if current_revenue < expected_revenue:
            self._create_alert(
                severity="warning",
                title="Low Revenue Alert",
                message=(
                    f"Revenue dropped to ${current_revenue:.2f} "
                    f"(threshold: ${expected_revenue:.2f})"
                ),
            )
            return True
        return False

    def check_volume_spike(
        self, current_volume: int, threshold: int = 100
    ) -> bool:
        """Alert when order volume exceeds *threshold*."""
        if current_volume > threshold:
            self._create_alert(
                severity="info",
                title="Volume Spike Detected",
                message=(
                    f"Order volume spike: {current_volume} orders "
                    f"(threshold: {threshold})"
                ),
            )
            return True
        return False

    def get_recent_alerts(self, limit: int = 20) -> list[dict]:
        """Return the most recent alerts, newest first."""
        return list(reversed(self.alert_history[-limit:]))

    # ---- internals ----

    def _create_alert(self, severity: str, title: str, message: str) -> None:
        alert = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "severity": severity,
            "title": title,
            "message": message,
        }
        self.alert_history.append(alert)

        if self.slack_webhook:
            self._send_slack(alert)

        logger.warning("ALERT [%s] %s: %s", severity.upper(), title, message)

    def _send_slack(self, alert: dict) -> None:
        colour_map = {"error": "#ff0000", "warning": "#ffaa00", "info": "#0000ff"}
        try:
            httpx.post(
                self.slack_webhook,  # type: ignore[arg-type]
                json={
                    "attachments": [
                        {
                            "color": colour_map.get(alert["severity"], "#808080"),
                            "title": alert["title"],
                            "text": alert["message"],
                            "footer": f"Alert at {alert['timestamp']}",
                        }
                    ]
                },
                timeout=5,
            )
        except Exception:
            logger.exception("Failed to send Slack alert")
