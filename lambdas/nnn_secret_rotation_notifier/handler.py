"""Notify Slack on every Secrets Manager rotation lifecycle step."""
from __future__ import annotations

import json
import logging
import os
import urllib.request

import boto3

log = logging.getLogger(__name__)
log.setLevel(logging.INFO)

_ALERT_STEPS = {"finishSecret", "rotationFailed"}


def _post_slack(webhook_url: str, message: str) -> None:
    data = json.dumps({"text": message}).encode("utf-8")
    req = urllib.request.Request(webhook_url, data=data, method="POST")
    req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=10) as resp:
        log.info("Slack POST status=%s", resp.status)


def handler(event: dict, context) -> dict:
    try:
        env = os.environ.get("NNN_ENV", "prod")
        slack_webhook = os.environ.get("NNN_SLACK_WEBHOOK_URL", "")

        secret_id: str = event.get("SecretId", event.get("secretId", ""))

        # Secrets Manager rotation events carry the step in ClientRequestToken or a
        # dedicated field depending on the rotation Lambda contract; fall back gracefully.
        step: str = event.get("Step", event.get("RequestType", ""))

        secret_name = secret_id.split(":")[-1] if ":" in secret_id else secret_id
        log.info("Rotation event: secret=%s step=%s env=%s", secret_name, step, env)

        if not slack_webhook:
            log.warning("NNN_SLACK_WEBHOOK_URL not set — skipping Slack notification")
            return {"statusCode": 200, "body": json.dumps({"status": "ok", "notified": False})}

        icon = ":white_check_mark:" if step == "finishSecret" else (
            ":rotating_light:" if step == "rotationFailed" else ":arrows_counterclockwise:"
        )
        message = f"{icon} [NNN] Secret rotation *{step}* for `{secret_name}` in *{env}*"
        _post_slack(slack_webhook, message)

        # Also post to #de-platform for completion / failure events
        de_platform_webhook = os.environ.get("NNN_DE_PLATFORM_SLACK_WEBHOOK_URL", "")
        if step in _ALERT_STEPS:
            alert_msg = (
                f"{icon} [NNN Platform Alert] Secret `{secret_name}` rotation step=*{step}* "
                f"(env={env}). Please verify credentials are updated."
            )
            if de_platform_webhook:
                _post_slack(de_platform_webhook, alert_msg)
            else:
                # Reuse the main webhook if no dedicated #de-platform webhook is configured
                _post_slack(slack_webhook, alert_msg)
            log.info("Sent #de-platform alert for step=%s", step)

        return {
            "statusCode": 200,
            "body": json.dumps({"status": "ok", "notified": True, "step": step}),
        }
    except Exception as exc:
        log.exception("Secret rotation notifier failed: %s", exc)
        return {"statusCode": 500, "body": json.dumps({"status": "error", "error": str(exc)})}
