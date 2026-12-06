"""Webhook alerting (no network)."""

import json

import pytest

from retailflow import notify


@pytest.mark.parametrize(
    "status,notify_on,expected",
    [
        ("FAILED", "failure", True),
        ("PARTIAL", "failure", True),
        ("SUCCESS", "failure", False),
        ("SUCCESS", "always", True),
        ("FAILED", "never", False),
    ],
)
def test_should_notify(status, notify_on, expected):
    assert notify.should_notify(status, notify_on) is expected


RUN = {
    "run_id": "r1",
    "status": "FAILED",
    "mode": "demo",
    "trigger": "schedule",
    "duration_s": 12.3,
    "failed_step": "dbt_build",
    "error_message": "fct_sales (error)",
}


def test_send_posts_to_webhook_only_when_configured(monkeypatch):
    sent = []

    class Response:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def fake_urlopen(request, timeout):
        sent.append(json.loads(request.data))
        return Response()

    monkeypatch.setattr(notify.urllib.request, "urlopen", fake_urlopen)
    monkeypatch.delenv("RETAILFLOW_ALERT_WEBHOOK_URL", raising=False)
    assert notify.send(RUN) is False
    monkeypatch.setenv("RETAILFLOW_ALERT_WEBHOOK_URL", "https://hooks.example.invalid/x")
    assert notify.send(RUN) is True
    assert "FAILED" in sent[0]["text"] and "dbt_build" in sent[0]["text"]


def test_send_never_raises_when_webhook_is_down(monkeypatch):
    def down(request, timeout):
        raise OSError("unreachable")

    monkeypatch.setattr(notify.urllib.request, "urlopen", down)
    monkeypatch.setenv("RETAILFLOW_ALERT_WEBHOOK_URL", "https://hooks.example.invalid/x")
    assert notify.send(RUN) is False
