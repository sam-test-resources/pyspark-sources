#!/usr/bin/env bash
# Submit a PySpark job as an EMR Spark step and poll until completion.
# Usage: ./scripts/submit_emr.sh <job_path> <run_date> [env]
set -euo pipefail

JOB_PATH="${1:?Usage: $0 <job_path> <run_date> [env]}"
RUN_DATE="${2:?Usage: $0 <job_path> <run_date> [env]}"
ENV="${3:-${NNN_ENV:-prod}}"

JOB_NAME="$(basename "${JOB_PATH}" .py)"
DATA_LAKE_BUCKET="nnn-data-lake-${ENV}"

echo "[submit_emr] job=${JOB_NAME} run_date=${RUN_DATE} env=${ENV}"

CLUSTER_ID="$(aws ssm get-parameter \
  --name "/nnn/${ENV}/emr/cluster_id" \
  --query 'Parameter.Value' \
  --output text)"

echo "[submit_emr] cluster_id=${CLUSTER_ID}"

STEP_ID="$(aws emr add-steps \
  --cluster-id "${CLUSTER_ID}" \
  --steps "Type=Spark,Name=${JOB_NAME},ActionOnFailure=CONTINUE,Args=[spark-submit,--deploy-mode,cluster,--py-files,s3://${DATA_LAKE_BUCKET}/dist/nnn_spark_lib.zip,s3://${DATA_LAKE_BUCKET}/scripts/${JOB_NAME}.py,--run-date,${RUN_DATE},--env,${ENV}]" \
  --query 'StepIds[0]' \
  --output text)"

echo "[submit_emr] submitted step_id=${STEP_ID}"

# Poll until COMPLETED or FAILED
while true; do
  STATUS="$(aws emr describe-step \
    --cluster-id "${CLUSTER_ID}" \
    --step-id "${STEP_ID}" \
    --query 'Step.Status.State' \
    --output text)"
  echo "[submit_emr] step_id=${STEP_ID} status=${STATUS}"
  case "${STATUS}" in
    COMPLETED)
      echo "[submit_emr] Step completed successfully."
      exit 0
      ;;
    FAILED|CANCELLED|INTERRUPTED)
      echo "[submit_emr] Step ended with status=${STATUS}." >&2
      exit 1
      ;;
    *)
      sleep 30
      ;;
  esac
done
