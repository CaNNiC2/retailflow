"""Failure notifications through an incoming webhook (Slack, Microsoft Teams, Discord, ...).

Configured with environment variables, so nothing secret lives in the repository:
- RETAILFLOW_ALERT_WEBHOOK_URL  webhook to POST to; unset = notifications off
- RETAILFLOW_NOTIFY_ON          failure (default) | always | never

A notification problem is logged and never fails the pipeline itself.
"""

from __future__ import annotations

import json
import os
import urllib.request

from retailflow.logging_utils import get_logger

log = get_logger("retailflow.notify")
ALERT_STATUSES = {"FAILED", "PARTIAL"}


def should_notify(status: str, notify_on: str | None = None) -> bool:
    notify_on = (notify_on or os.environ.get("RETAILFLOW_NOTIFY_ON", "failure")).lower()
    if notify_on == "always":
        return True
    if notify_on == "never":
        return False
    return status in ALERT_STATUSES


def format_message(run: dict) -> str:
    icon = {"SUCCESS": "OK", "PARTIAL": "WARNING", "FAILED": "FAILED"}.get(run["status"], "INFO")
    lines = [
        f"[RetailFlow] {icon}: pipeline run {run['status']} ({run['mode']}, {run['trigger']})",
        f"run_id: {run['run_id']}",
        f"duration: {run.get('duration_s') or 0:.0f}s",
    ]
    if run.get("failed_step"):
        lines.append(f"failed step: {run['failed_step']}")
    if run.get("error_message"):
        lines.append(f"error: {run['error_message'][:500]}")
    return "\n".join(lines)


def send(run: dict) -> bool:
    """Send a notification for a finished run if configured. Returns True if one was sent."""
    url = os.environ.get("RETAILFLOW_ALERT_WEBHOOK_URL")
    if not url or not should_notify(run["status"]):
        return False
    text = format_message(run)
    # "text" is read by Slack and Teams incoming webhooks, "content" by Discord.
    body = json.dumps({"text": text, "content": text}).encode()
    request = urllib.request.Request(
        url, data=body, headers={"Content-Type": "application/json"}, method="POST"
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            ok = 200 <= response.status < 300
    except Exception as exc:  # never let alerting break the pipeline
        log.warning("notification_failed", extra={"error": type(exc).__name__})
        return False
    log.info("notification_sent", extra={"run_id": run["run_id"], "ok": ok})
    return ok
