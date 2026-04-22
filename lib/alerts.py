from __future__ import annotations

import logging
import os

import boto3

from lib.config import JobConfig
from lib.dq_checks import DQResult

logger = logging.getLogger(__name__)


def _sns_publish(message: str, subject: str, cfg: JobConfig) -> None:
    """Post message to SNS; swallows all exceptions so alerts never kill a job."""
    topic_arn = os.environ.get("NNN_SNS_TOPIC_ARN", "")
    if not cfg.alerts_enabled or not topic_arn:
        return
    try:
        sns = boto3.client("sns")
        sns.publish(TopicArn=topic_arn, Message=message, Subject=subject)
    except Exception:
        # Intentionally broad — a failed alert must not surface as a job error.
        logger.exception("SNS publish failed (swallowed)")


def publish_job_success(
    job_name: str,
    *,
    row_count: int,
    duration_secs: float,
    cfg: JobConfig,
) -> None:
    """Notify on successful job completion."""
    subject = f"[NNN][{cfg.env}] SUCCESS: {job_name}"
    message = (
        f"[NNN][{cfg.env}] Job '{job_name}' completed successfully.\n"
        f"  run_date    : {cfg.run_date}\n"
        f"  run_id      : {cfg.run_id}\n"
        f"  rows written: {row_count:,}\n"
        f"  duration    : {duration_secs:.1f}s"
    )
    logger.info(message)
    _sns_publish(message, subject, cfg)


def publish_job_failure(
    job_name: str,
    *,
    error: Exception,
    cfg: JobConfig,
) -> None:
    """Notify on job failure."""
    subject = f"[NNN][{cfg.env}] FAILURE: {job_name}"
    message = (
        f"[NNN][{cfg.env}] Job '{job_name}' FAILED.\n"
        f"  run_date : {cfg.run_date}\n"
        f"  run_id   : {cfg.run_id}\n"
        f"  error    : {type(error).__name__}: {error}"
    )
    logger.error(message)
    _sns_publish(message, subject, cfg)


def publish_dq_warning(
    job_name: str,
    *,
    dq_result: DQResult,
    cfg: JobConfig,
) -> None:
    """Notify when data quality checks produce warnings."""
    subject = f"[NNN][{cfg.env}] DQ WARNING: {job_name}"
    checks_summary = "\n".join(
        f"  {c['status']:4s}  {c['name']}: {c['detail']}"
        for c in dq_result.checks
        if c["status"] != "PASS"
    )
    message = (
        f"[NNN][{cfg.env}] DQ warnings for job '{job_name}'.\n"
        f"  run_date : {cfg.run_date}\n"
        f"  run_id   : {cfg.run_id}\n"
        f"  overall  : {dq_result.overall}\n"
        f"{checks_summary}"
    )
    logger.warning(message)
    _sns_publish(message, subject, cfg)
