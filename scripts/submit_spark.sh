#!/usr/bin/env bash
set -euo pipefail

# Load env if present
if [ -f configs/.env ]; then
  source configs/.env
fi

# Defaults
KAFKA_BROKER="${KAFKA_BROKER:-localhost:9092}"
MINIO_ENDPOINT="${MINIO_ENDPOINT:-http://localhost:9000}"
MINIO_ACCESS_KEY="${MINIO_ACCESS_KEY:-minio}"
MINIO_SECRET_KEY="${MINIO_SECRET_KEY:-minio123}"
SNOWFLAKE_ENABLED="${SNOWFLAKE_ENABLED:-false}"

# Spark Connectors (Kafka + S3A + Snowflake)
PKGS="org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262"
if [ "$SNOWFLAKE_ENABLED" = "true" ]; then
  PKGS="$PKGS,net.snowflake:snowflake-jdbc:3.16.1,net.snowflake:spark-snowflake_2.12:2.13.4-spark_3.4"
fi

# Submit
spark-submit   --packages "$PKGS"   --conf "spark.hadoop.fs.s3a.access.key=$MINIO_ACCESS_KEY"   --conf "spark.hadoop.fs.s3a.secret.key=$MINIO_SECRET_KEY"   --conf "spark.hadoop.fs.s3a.endpoint=$(echo $MINIO_ENDPOINT | sed 's~http://~~g' | sed 's~https://~~g')"   --conf "spark.hadoop.fs.s3a.path.style.access=true"   --conf "spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem"   --conf "spark.sql.session.timeZone=UTC"   --properties-file configs/spark-defaults.conf   spark_jobs/streaming_job.py   --kafka-broker "$KAFKA_BROKER"   --kafka-topic "${KAFKA_TOPIC:-telemetry.raw}"   --s3-prefix "s3a://"
