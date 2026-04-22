"""Route DQ results from SQS: PASS→CloudWatch, WARN→Slack, FAIL→Slack+PagerDuty."""
from __future__ import annotations

import json
import logging
import os
import urllib.request
import urllib.error

import boto3

log = logging.getLogger(__name__)
log.setLevel(logging.INFO)

_CW_NAMESPACE = "NNN/DataQuality"

_cw = boto3.client("cloudwatch")


def _post_http(url: str, payload: dict, headers: dict | None = None) -> None:
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data, method="POST")
    req.add_header("Content-Type", "application/json")
    if headers:
        for k, v in headers.items():
            req.add_header(k, v)
    with urllib.request.urlopen(req, timeout=10) as resp:
        log.info("HTTP POST %s → %s", url, resp.status)


def _post_slack(webhook_url: str, message: str) -> None:
    _post_http(webhook_url, {"text": message})


def _send_pagerduty(routing_key: str, summary: str, severity: str = "warning") -> None:
    payload = {
        "routing_key": routing_key,
        "event_action": "trigger",
        "payload": {
            "summary": summary,
            "severity": severity,
            "source": "nnn-dq-result-router",
        },
    }
    _post_http("https://events.pagerduty.com/v2/enqueue", payload)


def _put_cw_metric(metric_name: str, job_name: str) -> None:
    _cw.put_metric_data(
        Namespace=_CW_NAMESPACE,
        MetricData=[
            {
                "MetricName": metric_name,
                "Dimensions": [{"Name": "JobName", "Value": job_name}],
                "Value": 1,
                "Unit": "Count",
            }
        ],
    )


def handler(event: dict, context) -> dict:
    try:
        slack_webhook = os.environ.get("NNN_SLACK_WEBHOOK_URL", "")
        pd_routing_key = os.environ.get("NNN_PAGERDUTY_ROUTING_KEY", "")

        processed = []
        for record in event.get("Records", []):
            body = json.loads(record["body"])
            job_name = body.get("job_name", "unknown")
            overall = body.get("overall", "UNKNOWN").upper()
            checks = body.get("checks", [])

            log.info("DQ result job=%s overall=%s", job_name, overall)

            if overall == "PASS":
                _put_cw_metric("DQPass", job_name)

            elif overall == "WARN":
                _put_cw_metric("DQWarn", job_name)
                if slack_webhook:
                    failed_checks = [c for c in checks if c.get("status") != "PASS"]
                    details = "\n".join(
                        f"  • {c['name']}: {c.get('detail', '')}" for c in failed_checks
                    )
                    msg = f":warning: [NNN DQ WARN] *{job_name}*\n{details}"
                    _post_slack(slack_webhook, msg)

            elif overall == "FAIL":
                _put_cw_metric("DQFail", job_name)
                failed_checks = [c for c in checks if c.get("status") == "FAIL"]
                details = "\n".join(
                    f"  • {c['name']}: {c.get('detail', '')}" for c in failed_checks
                )
                slack_msg = f":red_circle: [NNN DQ FAIL] *{job_name}*\n{details}"
                if slack_webhook:
                    _post_slack(slack_webhook, slack_msg)
                if pd_routing_key:
                    summary = f"[NNN] DQ FAIL for {job_name}: {len(failed_checks)} check(s) failed"
                    _send_pagerduty(pd_routing_key, summary, severity="warning")

            else:
                log.warning("Unknown DQ overall status '%s' for job %s", overall, job_name)

            processed.append({"job_name": job_name, "overall": overall})

        return {
            "statusCode": 200,
            "body": json.dumps({"status": "ok", "processed": processed}),
        }
    except Exception as exc:
        log.exception("DQ result router failed: %s", exc)
        return {"statusCode": 500, "body": json.dumps({"status": "error", "error": str(exc)})}
