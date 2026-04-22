"""Hourly DLQ requeue: retry up to 3 times then park failed messages in DynamoDB."""
from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone

import boto3

log = logging.getLogger(__name__)
log.setLevel(logging.INFO)

_DYNAMO_TABLE = "nnn-pipeline-errors"
_MAX_RETRIES = 3
_MAX_MESSAGES = 10

_sqs = boto3.client("sqs")
_dynamodb = boto3.resource("dynamodb")
_table = _dynamodb.Table(_DYNAMO_TABLE)


def handler(event: dict, context) -> dict:
    try:
        dlq_urls_raw = os.environ.get("NNN_DLQ_URLS", "")
        dlq_urls = [u.strip() for u in dlq_urls_raw.split(",") if u.strip()]

        if not dlq_urls:
            log.warning("NNN_DLQ_URLS is empty — nothing to process")
            return {"statusCode": 200, "body": json.dumps({"status": "ok", "requeued": 0, "parked": 0})}

        total_requeued = 0
        total_parked = 0

        for dlq_url in dlq_urls:
            main_queue_url = dlq_url.replace("-dlq", "")
            log.info("Processing DLQ: %s → main: %s", dlq_url, main_queue_url)

            resp = _sqs.receive_message(
                QueueUrl=dlq_url,
                MaxNumberOfMessages=_MAX_MESSAGES,
                MessageAttributeNames=["All"],
                AttributeNames=["All"],
            )
            messages = resp.get("Messages", [])
            log.info("Received %d messages from %s", len(messages), dlq_url)

            for msg in messages:
                receipt_handle = msg["ReceiptHandle"]
                try:
                    body = json.loads(msg["Body"])
                except (json.JSONDecodeError, KeyError):
                    body = {"raw": msg["Body"]}

                retry_count = int(
                    msg.get("MessageAttributes", {})
                    .get("retry_count", {})
                    .get("StringValue", "0")
                )

                if retry_count < _MAX_RETRIES:
                    new_retry = retry_count + 1
                    _sqs.send_message(
                        QueueUrl=main_queue_url,
                        MessageBody=json.dumps(body),
                        MessageAttributes={
                            "retry_count": {
                                "StringValue": str(new_retry),
                                "DataType": "Number",
                            }
                        },
                    )
                    _sqs.delete_message(QueueUrl=dlq_url, ReceiptHandle=receipt_handle)
                    log.info(
                        "Requeued message to %s with retry_count=%d", main_queue_url, new_retry
                    )
                    total_requeued += 1
                else:
                    failed_at = datetime.now(tz=timezone.utc).isoformat()
                    _table.put_item(
                        Item={
                            "job_name": body.get("job_name", "unknown"),
                            "failed_at": failed_at,
                            "error_type": body.get("error_type", "unknown"),
                            "payload": json.dumps(body),
                            "retry_count": retry_count,
                            "dlq_url": dlq_url,
                        }
                    )
                    _sqs.delete_message(QueueUrl=dlq_url, ReceiptHandle=receipt_handle)
                    log.warning(
                        "Parked exhausted message (retry_count=%d) to DynamoDB table=%s",
                        retry_count,
                        _DYNAMO_TABLE,
                    )
                    total_parked += 1

        return {
            "statusCode": 200,
            "body": json.dumps({"status": "ok", "requeued": total_requeued, "parked": total_parked}),
        }
    except Exception as exc:
        log.exception("Dead letter requeue failed: %s", exc)
        return {"statusCode": 500, "body": json.dumps({"status": "error", "error": str(exc)})}
