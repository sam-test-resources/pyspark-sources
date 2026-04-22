"""Validate raw landing files on S3: name pattern, non-empty, non-binary, size > 1 KB."""
from __future__ import annotations

import json
import logging
import os
import re

import boto3

log = logging.getLogger(__name__)
log.setLevel(logging.INFO)

_FILENAME_RE = re.compile(
    r"^nnn_[a-z0-9]+_[a-z0-9_]+_\d{4}-\d{2}-\d{2}\.(csv|parquet|json)$",
    re.IGNORECASE,
)
_MIN_SIZE_BYTES = 1024  # 1 KB
_CW_NAMESPACE = "NNN/DataLake"

_s3 = boto3.client("s3")
_cw = boto3.client("cloudwatch")


def _is_binary(first_line: bytes) -> bool:
    """Heuristic: contains null bytes → likely binary."""
    return b"\x00" in first_line


def _record_failure(bucket: str, key: str, reason: str) -> None:
    log.warning("Validation FAILED s3://%s/%s reason=%s", bucket, key, reason)
    _cw.put_metric_data(
        Namespace=_CW_NAMESPACE,
        MetricData=[
            {
                "MetricName": "LandingValidationFailure",
                "Dimensions": [{"Name": "Bucket", "Value": bucket}],
                "Value": 1,
                "Unit": "Count",
            }
        ],
    )


def handler(event: dict, context) -> dict:
    try:
        results = []
        for record in event.get("Records", []):
            s3_info = record["s3"]
            bucket = s3_info["bucket"]["name"]
            key = s3_info["object"]["key"]
            filename = key.split("/")[-1]
            log.info("Validating s3://%s/%s", bucket, key)

            failure_reason: str | None = None

            # 1. Filename pattern check
            if not _FILENAME_RE.match(filename):
                failure_reason = f"filename_pattern_mismatch: {filename}"

            # 2. Size check
            if failure_reason is None:
                head = _s3.head_object(Bucket=bucket, Key=key)
                size = head["ContentLength"]
                if size < _MIN_SIZE_BYTES:
                    failure_reason = f"file_too_small: {size} bytes"

            # 3. First-line content check
            if failure_reason is None:
                resp = _s3.get_object(Bucket=bucket, Key=key, Range="bytes=0-4095")
                chunk = resp["Body"].read(4096)
                first_line = chunk.split(b"\n", 1)[0]
                if not first_line.strip():
                    failure_reason = "empty_first_line"
                elif _is_binary(first_line):
                    failure_reason = "binary_content_detected"

            if failure_reason:
                _record_failure(bucket, key, failure_reason)
                invalid_key = f"_invalid/{key}"
                _s3.copy_object(
                    CopySource={"Bucket": bucket, "Key": key},
                    Bucket=bucket,
                    Key=invalid_key,
                )
                _s3.delete_object(Bucket=bucket, Key=key)
                log.info("Moved invalid file to s3://%s/%s", bucket, invalid_key)
                results.append({"key": key, "valid": False, "reason": failure_reason})
            else:
                log.info("Validation PASSED s3://%s/%s", bucket, key)
                results.append({"key": key, "valid": True})

        return {
            "statusCode": 200,
            "body": json.dumps({"status": "ok", "results": results}),
        }
    except Exception as exc:
        log.exception("S3 landing validator failed: %s", exc)
        return {"statusCode": 500, "body": json.dumps({"status": "error", "error": str(exc)})}
