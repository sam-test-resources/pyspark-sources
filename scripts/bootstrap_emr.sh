#!/bin/bash
# EMR bootstrap action: install nnn_spark_lib onto cluster nodes from S3.
set -e

ENV="${1:-prod}"
DATA_LAKE_BUCKET="nnn-data-lake-${ENV}"

echo "[bootstrap_emr] Installing nnn_spark_lib from s3://${DATA_LAKE_BUCKET}/dist/"

aws s3 cp "s3://${DATA_LAKE_BUCKET}/dist/nnn_spark_lib.zip" /tmp/
cd /tmp && unzip nnn_spark_lib.zip -d nnn_spark_lib
pip install /tmp/nnn_spark_lib/ --quiet

echo "[bootstrap_emr] nnn_spark_lib installed successfully."
