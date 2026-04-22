"""Scale out the EMR TASK instance fleet when pending YARN containers exceed threshold."""
from __future__ import annotations

import json
import logging
import os

import boto3

log = logging.getLogger(__name__)
log.setLevel(logging.INFO)

_SCALE_OUT_STEP = 5
_MAX_TASK_PLUS_CORE = 50

_ssm = boto3.client("ssm")
_emr = boto3.client("emr")


def handler(event: dict, context) -> dict:
    try:
        env = os.environ.get("NNN_ENV", "prod")

        param = _ssm.get_parameter(Name=f"/nnn/{env}/emr/cluster_id", WithDecryption=False)
        cluster_id = param["Parameter"]["Value"]
        log.info("Autoscaler triggered for cluster_id=%s env=%s", cluster_id, env)

        fleets_resp = _emr.list_instance_fleets(ClusterId=cluster_id)
        fleets = fleets_resp["InstanceFleets"]

        task_fleet = None
        core_spot_capacity = 0
        for fleet in fleets:
            if fleet["InstanceFleetType"] == "TASK":
                task_fleet = fleet
            elif fleet["InstanceFleetType"] == "CORE":
                core_spot_capacity += fleet.get("ProvisionedSpotCapacity", 0)

        if task_fleet is None:
            log.warning("No TASK fleet found for cluster %s — skipping scale-out", cluster_id)
            return {
                "statusCode": 200,
                "body": json.dumps({"status": "no_task_fleet"}),
            }

        fleet_id = task_fleet["Id"]
        current_spot = task_fleet.get("TargetSpotCapacity", 0)
        headroom = _MAX_TASK_PLUS_CORE - core_spot_capacity - current_spot
        add = min(_SCALE_OUT_STEP, max(0, headroom))

        if add == 0:
            log.info(
                "Already at capacity ceiling (core=%d task=%d max=%d) — no scale-out",
                core_spot_capacity,
                current_spot,
                _MAX_TASK_PLUS_CORE,
            )
            return {
                "statusCode": 200,
                "body": json.dumps({"status": "at_capacity", "current_spot": current_spot}),
            }

        new_spot = current_spot + add
        _emr.modify_instance_fleet(
            ClusterId=cluster_id,
            InstanceFleet={
                "InstanceFleetId": fleet_id,
                "TargetSpotCapacity": new_spot,
            },
        )
        log.info(
            "Scaled TASK fleet %s from %d → %d spot instances",
            fleet_id,
            current_spot,
            new_spot,
        )

        return {
            "statusCode": 200,
            "body": json.dumps(
                {
                    "status": "scaled_out",
                    "fleet_id": fleet_id,
                    "previous_spot": current_spot,
                    "new_spot": new_spot,
                }
            ),
        }
    except Exception as exc:
        log.exception("EMR autoscaler failed: %s", exc)
        return {"statusCode": 500, "body": json.dumps({"status": "error", "error": str(exc)})}
