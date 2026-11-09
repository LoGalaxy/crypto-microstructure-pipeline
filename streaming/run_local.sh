#!/usr/bin/env bash
# Lance un job PySpark en local avec le connecteur Kafka.
# Usage : ./streaming/run_local.sh <script.py> [arguments du script]
set -euo pipefail

SPARK_VERSION=$(python -c "import pyspark; print(pyspark.__version__)")
KAFKA_PACKAGE="org.apache.spark:spark-sql-kafka-0-10_2.12:${SPARK_VERSION}"

export PYSPARK_PYTHON="$(which python)"

echo "Spark ${SPARK_VERSION} | package ${KAFKA_PACKAGE}"
exec spark-submit --packages "${KAFKA_PACKAGE}" "$@"