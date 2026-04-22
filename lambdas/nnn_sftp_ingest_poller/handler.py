"""Poll an SFTP server every 15 min and ingest new billing drop files to S3."""
from __future__ import annotations

import io
import json
import logging
import os
from datetime import date

import boto3
import paramiko
from paramiko.ssh_exception import AuthenticationException, NoValidConnectionsError

log = logging.getLogger(__name__)
log.setLevel(logging.INFO)

_SFTP_REMOTE_DIR = "/billing/drops/"
_CW_NAMESPACE = "NNN/Integrations"

_ssm = boto3.client("ssm")
_secrets = boto3.client("secretsmanager")
_s3 = boto3.client("s3")
_cw = boto3.client("cloudwatch")


def _get_ssm(name: str) -> str:
    return _ssm.get_parameter(Name=name, WithDecryption=False)["Parameter"]["Value"]


def handler(event: dict, context) -> dict:
    try:
        env = os.environ.get("NNN_ENV", "prod")
        bucket = os.environ.get("NNN_DATA_LAKE_BUCKET", f"nnn-data-lake-{env}")
        today = str(date.today())

        sftp_host = _get_ssm(f"/nnn/{env}/sftp_rsp/host")
        sftp_port = int(_get_ssm(f"/nnn/{env}/sftp_rsp/port"))
        sftp_user = _get_ssm(f"/nnn/{env}/sftp_rsp/user")

        secret_val = _secrets.get_secret_value(SecretId=f"nnn/{env}/sftp_rsp/credentials")
        private_key_str = json.loads(secret_val["SecretString"])["private_key"]

        pkey = paramiko.RSAKey.from_private_key(io.StringIO(private_key_str))

        try:
            transport = paramiko.Transport((sftp_host, sftp_port))
            transport.connect(username=sftp_user, pkey=pkey)
        except (NoValidConnectionsError, AuthenticationException) as exc:
            log.error("SFTP connection failed host=%s user=%s: %s", sftp_host, sftp_user, exc)
            return {"statusCode": 500, "body": json.dumps({"status": "error", "error": str(exc)})}

        sftp = paramiko.SFTPClient.from_transport(transport)

        ingested = 0
        try:
            remote_files = sftp.listdir(_SFTP_REMOTE_DIR)
            log.info("Found %d files in SFTP dir %s", len(remote_files), _SFTP_REMOTE_DIR)

            s3_prefix = f"integrations/sftp_landing/rsp_billing/run_date={today}/"

            # Build existing S3 keys for deduplication
            paginator = _s3.get_paginator("list_objects_v2")
            existing_keys: set[str] = set()
            for page in paginator.paginate(Bucket=bucket, Prefix=s3_prefix):
                for obj in page.get("Contents", []):
                    existing_keys.add(obj["Key"].split("/")[-1])

            for fname in remote_files:
                if fname in existing_keys:
                    log.info("Skipping already-ingested file: %s", fname)
                    continue

                remote_path = _SFTP_REMOTE_DIR + fname
                local_path = f"/tmp/{fname}"
                sftp.get(remote_path, local_path)

                s3_key = f"{s3_prefix}{fname}"
                _s3.upload_file(local_path, bucket, s3_key)
                log.info("Uploaded %s → s3://%s/%s", fname, bucket, s3_key)
                ingested += 1
        finally:
            sftp.close()
            transport.close()

        _cw.put_metric_data(
            Namespace=_CW_NAMESPACE,
            MetricData=[
                {
                    "MetricName": "SFTPFilesIngested",
                    "Dimensions": [{"Name": "Env", "Value": env}],
                    "Value": ingested,
                    "Unit": "Count",
                }
            ],
        )
        log.info("Ingested %d new files from SFTP", ingested)

        return {
            "statusCode": 200,
            "body": json.dumps({"status": "ok", "ingested": ingested, "run_date": today}),
        }
    except Exception as exc:
        log.exception("SFTP ingest poller failed: %s", exc)
        return {"statusCode": 500, "body": json.dumps({"status": "error", "error": str(exc)})}
