"""Trigger a Spark step on an existing EMR cluster via EventBridge or direct invoke."""
from __future__ import annotations

import json
import logging
import os

import boto3

log = logging.getLogger(__name__)
log.setLevel(logging.INFO)

_ssm = boto3.client("ssm")
_emr = boto3.client("emr")


def handler(event: dict, context) -> dict:
    try:
        job_name = event["job_name"]
        run_date = event["run_date"]
        env = event.get("env", os.environ.get("NNN_ENV", "prod"))

        param = _ssm.get_parameter(Name=f"/nnn/{env}/emr/cluster_id", WithDecryption=False)
        cluster_id = param["Parameter"]["Value"]
        log.info("Resolved cluster_id=%s for env=%s", cluster_id, env)

        script_uri = f"s3://nnn-data-lake-{env}/scripts/{job_name}.py"
        step = {
            "Name": f"{job_name}_{run_date}",
            "ActionOnFailure": "CONTINUE",
            "HadoopJarStep": {
                "Jar": "command-runner.jar",
                "Args": [
                    "spark-submit",
                    "--deploy-mode",
                    "cluster",
                    "--py-files",
                    f"s3://nnn-data-lake-{env}/dist/nnn_spark_lib.zip",
                    script_uri,
                    "--run-date",
                    run_date,
                    "--env",
                    env,
                ],
            },
        }

        response = _emr.add_job_flow_steps(JobFlowId=cluster_id, Steps=[step])
        step_id = response["StepIds"][0]
        log.info("Submitted step_id=%s for job=%s run_date=%s", step_id, job_name, run_date)

        return {
            "statusCode": 200,
            "body": json.dumps({"status": "ok", "step_id": step_id, "cluster_id": cluster_id}),
        }
    except Exception as exc:
        log.exception("EMR job trigger failed: %s", exc)
        return {"statusCode": 500, "body": json.dumps({"status": "error", "error": str(exc)})}
