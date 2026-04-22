#!/usr/bin/env bash
# Start an AWS Glue job run and poll until completion.
# Usage: ./scripts/submit_glue.sh <glue_job_name> <run_date> [env]
set -euo pipefail

GLUE_JOB_NAME="${1:?Usage: $0 <glue_job_name> <run_date> [env]}"
RUN_DATE="${2:?Usage: $0 <glue_job_name> <run_date> [env]}"
ENV="${3:-${NNN_ENV:-prod}}"

echo "[submit_glue] job=${GLUE_JOB_NAME} run_date=${RUN_DATE} env=${ENV}"

RUN_ID="$(aws glue start-job-run \
  --job-name "${GLUE_JOB_NAME}" \
  --arguments "--run-date=${RUN_DATE},--env=${ENV}" \
  --query 'JobRunId' \
  --output text)"

echo "[submit_glue] started run_id=${RUN_ID}"

# Poll until the run reaches a terminal state
while true; do
  STATUS="$(aws glue get-job-run \
    --job-name "${GLUE_JOB_NAME}" \
    --run-id "${RUN_ID}" \
    --query 'JobRun.JobRunState' \
    --output text)"
  echo "[submit_glue] run_id=${RUN_ID} status=${STATUS}"
  case "${STATUS}" in
    SUCCEEDED)
      echo "[submit_glue] Glue job completed successfully."
      exit 0
      ;;
    FAILED|ERROR|TIMEOUT|STOPPED)
      echo "[submit_glue] Glue job ended with status=${STATUS}." >&2
      exit 1
      ;;
    *)
      sleep 30
      ;;
  esac
done
