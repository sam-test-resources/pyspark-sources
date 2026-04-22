"""Register Hive-style S3 partitions in AWS Glue when new objects are created."""
from __future__ import annotations

import json
import logging
import os

import boto3
from botocore.exceptions import ClientError

log = logging.getLogger(__name__)
log.setLevel(logging.INFO)

_glue = boto3.client("glue")


def _parse_partition_values(segments: list[str]) -> tuple[list[str], list[str]]:
    """Return (keys, values) parsed from Hive-style key=value path segments."""
    keys, values = [], []
    for seg in segments:
        if "=" in seg:
            k, v = seg.split("=", 1)
            keys.append(k)
            values.append(v)
    return keys, values


def handler(event: dict, context) -> dict:
    try:
        registered = []
        for record in event.get("Records", []):
            s3_info = record["s3"]
            bucket = s3_info["bucket"]["name"]
            key = s3_info["object"]["key"]
            log.info("Processing s3://%s/%s", bucket, key)

            parts = key.strip("/").split("/")
            # Expected key layout: <prefix>/<database>/<table>/<partition_segments...>/<file>
            if len(parts) < 4:
                log.warning("Key %s has too few path segments, skipping", key)
                continue

            database = parts[1]
            table = parts[2]
            partition_segments = parts[3:-1]  # drop the filename at the end

            if not partition_segments:
                log.warning("No partition segments found in key %s, skipping", key)
                continue

            keys, values = _parse_partition_values(partition_segments)
            if not keys:
                log.warning("No key=value segments in %s, skipping", key)
                continue

            partition_location = "s3://{}/{}".format(
                bucket, "/".join(parts[: 3 + len(partition_segments)])
            )

            input_partition = {
                "Values": values,
                "StorageDescriptor": {
                    "Location": partition_location,
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe"},
                    "Compressed": False,
                    "NumberOfBuckets": -1,
                    "StoredAsSubDirectories": False,
                },
            }

            try:
                _glue.batch_create_partition(
                    DatabaseName=database,
                    TableName=table,
                    PartitionInputList=[input_partition],
                )
                log.info("Registered partition %s in %s.%s", values, database, table)
                registered.append({"database": database, "table": table, "values": values})
            except ClientError as exc:
                if exc.response["Error"]["Code"] == "AlreadyExistsException":
                    log.info("Partition %s already exists in %s.%s — ignoring", values, database, table)
                else:
                    raise

        return {
            "statusCode": 200,
            "body": json.dumps({"status": "ok", "registered": registered}),
        }
    except Exception as exc:
        log.exception("Glue partition registrar failed: %s", exc)
        return {"statusCode": 500, "body": json.dumps({"status": "error", "error": str(exc)})}
