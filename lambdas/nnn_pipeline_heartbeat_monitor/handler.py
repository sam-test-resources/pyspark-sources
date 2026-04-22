"""Monitor pipeline SLAs every 30 min via CloudWatch Logs Insights queries."""
from __future__ import annotations

import json
import logging
import os
import time

import boto3
from botocore.exceptions import ClientError

log = logging.getLogger(__name__)
log.setLevel(logging.INFO)

_CW_NAMESPACE = "NNN/Pipeline"
_QUERY_POLL_INTERVAL = 2   # seconds between status checks
_QUERY_MAX_WAIT = 60       # seconds before giving up on a single query

_ssm = boto3.client("ssm")
_cw = boto3.client("cloudwatch")
_sns = boto3.client("sns")
_logs = boto3.client("logs")


def _run_insights_query(log_group: str, query: str, start_time: int, end_time: int) -> list[list]:
    """Start a CloudWatch Logs Insights query and poll until complete. Returns result rows."""
    resp = _logs.start_query(
        logGroupName=log_group,
        startTime=start_time,
        endTime=end_time,
        queryString=query,
        limit=1,
    )
    query_id = resp["queryId"]

    elapsed = 0
    while elapsed < _QUERY_MAX_WAIT:
        result = _logs.get_query_results(queryId=query_id)
        status = result["status"]
        if status == "Complete":
            return result.get("results", [])
        if status in ("Failed", "Cancelled", "Timeout"):
            log.warning("Insights query %s ended with status=%s", query_id, status)
            return []
        time.sleep(_QUERY_POLL_INTERVAL)
        elapsed += _QUERY_POLL_INTERVAL

    log.warning("Insights query %s timed out after %ds", query_id, _QUERY_MAX_WAIT)
    return []


def handler(event: dict, context) -> dict:
    try:
        env = os.environ.get("NNN_ENV", "prod")
        sns_topic_arn = os.environ.get("NNN_SNS_TOPIC_ARN", "")

        # Load heartbeat config from env var or SSM
        config_raw = os.environ.get("NNN_HEARTBEAT_CONFIG", "")
        if not config_raw or config_raw == "[]":
            try:
                config_raw = _ssm.get_parameter(
                    Name=f"/nnn/{env}/heartbeat_config", WithDecryption=False
                )["Parameter"]["Value"]
            except ClientError:
                log.warning("Could not load heartbeat config from SSM")
                config_raw = "[]"

        heartbeat_jobs: list[dict] = json.loads(config_raw)
        if not heartbeat_jobs:
            log.info("No heartbeat jobs configured")
            return {"statusCode": 200, "body": json.dumps({"status": "ok", "misses": []})}

        now = int(time.time())
        misses = []

        for job_cfg in heartbeat_jobs:
            job_name: str = job_cfg["job_name"]
            sla_minutes: int = int(job_cfg["sla_window_minutes"])
            log_group: str = job_cfg["log_group"]

            start_time = now - sla_minutes * 60
            query = (
                'fields @timestamp, @message '
                '| filter @message like /job_status=COMPLETED/ '
                f'| filter @message like /{job_name}/ '
                '| sort @timestamp desc '
                '| limit 1'
            )

            log.info("Checking heartbeat job=%s log_group=%s sla=%dm", job_name, log_group, sla_minutes)
            results = _run_insights_query(log_group, query, start_time, now)

            if not results:
                log.warning("Heartbeat MISS for job=%s (no COMPLETED event in last %dm)", job_name, sla_minutes)
                misses.append(job_name)

                _cw.put_metric_data(
                    Namespace=_CW_NAMESPACE,
                    MetricData=[
                        {
                            "MetricName": "HeartbeatMiss",
                            "Dimensions": [{"Name": "JobName", "Value": job_name}],
                            "Value": 1,
                            "Unit": "Count",
                        }
                    ],
                )

                if sns_topic_arn:
                    _sns.publish(
                        TopicArn=sns_topic_arn,
                        Subject=f"[NNN] Heartbeat miss: {job_name}",
                        Message=(
                            f"Pipeline heartbeat monitor detected no COMPLETED event "
                            f"for job '{job_name}' within the last {sla_minutes} minutes.\n"
                            f"Environment: {env}\nLog group: {log_group}"
                        ),
                    )
            else:
                log.info("Heartbeat OK for job=%s", job_name)

        return {
            "statusCode": 200,
            "body": json.dumps({"status": "ok", "misses": misses}),
        }
    except Exception as exc:
        log.exception("Pipeline heartbeat monitor failed: %s", exc)
        return {"statusCode": 500, "body": json.dumps({"status": "error", "error": str(exc)})}
