"""Convert ACCC metrics Parquet output to JSON + XLSX and publish to compliance S3 bucket."""
from __future__ import annotations

import io
import json
import logging
import os

import boto3
import pandas as pd

log = logging.getLogger(__name__)
log.setLevel(logging.INFO)

_s3 = boto3.client("s3")


def handler(event: dict, context) -> dict:
    try:
        env = os.environ.get("NNN_ENV", "prod")
        compliance_bucket = f"nnn-compliance-{env}"

        # SNS wraps the message in a Records list
        sns_message = json.loads(event["Records"][0]["Sns"]["Message"])
        job_name = sns_message["job_name"]
        run_date = sns_message["run_date"]
        s3_output_path = sns_message["s3_output_path"]  # e.g. s3://bucket/prefix/

        log.info("Publishing compliance report job=%s run_date=%s src=%s", job_name, run_date, s3_output_path)

        # Parse s3://bucket/key from s3_output_path
        path_no_scheme = s3_output_path.removeprefix("s3://")
        src_bucket, _, src_prefix = path_no_scheme.partition("/")

        # List and concatenate all Parquet part files
        paginator = _s3.get_paginator("list_objects_v2")
        frames = []
        for page in paginator.paginate(Bucket=src_bucket, Prefix=src_prefix):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith(".parquet"):
                    resp = _s3.get_object(Bucket=src_bucket, Key=obj["Key"])
                    frames.append(pd.read_parquet(io.BytesIO(resp["Body"].read()), engine="pyarrow"))

        if not frames:
            raise ValueError(f"No Parquet files found at {s3_output_path}")

        df = pd.concat(frames, ignore_index=True)
        log.info("Loaded %d rows from Parquet source", len(df))

        # Write JSON
        json_local = f"/tmp/accc_metrics_{run_date}.json"
        df.to_json(json_local, orient="records", indent=2)

        # Write XLSX
        xlsx_local = f"/tmp/accc_metrics_{run_date}.xlsx"
        df.to_excel(xlsx_local, index=False, engine="openpyxl")

        # Upload both files
        dest_prefix = f"accc_reports/{run_date}/"
        json_key = f"{dest_prefix}accc_metrics_{run_date}.json"
        xlsx_key = f"{dest_prefix}accc_metrics_{run_date}.xlsx"

        _s3.upload_file(json_local, compliance_bucket, json_key)
        _s3.upload_file(xlsx_local, compliance_bucket, xlsx_key)

        json_uri = f"s3://{compliance_bucket}/{json_key}"
        xlsx_uri = f"s3://{compliance_bucket}/{xlsx_key}"
        log.info("Uploaded JSON=%s XLSX=%s", json_uri, xlsx_uri)

        return {
            "statusCode": 200,
            "body": json.dumps({"status": "ok", "json_uri": json_uri, "xlsx_uri": xlsx_uri}),
        }
    except Exception as exc:
        log.exception("Compliance report publisher failed: %s", exc)
        return {"statusCode": 500, "body": json.dumps({"status": "error", "error": str(exc)})}
