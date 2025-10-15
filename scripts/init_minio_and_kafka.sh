#!/usr/bin/env bash
set -euo pipefail

# Create MinIO buckets (mc container already does this, but this is idempotent if you want to re-run)
docker compose exec -T mc sh -lc "mc mb --ignore-existing local/og-raw; mc mb --ignore-existing local/og-curated; mc mb --ignore-existing local/og-anomalies"

# Create Kafka topic using rpk (Redpanda CLI)
docker compose exec -T redpanda bash -lc "rpk topic create telemetry.raw --brokers=redpanda:9092 --replicas=1 --partitions=3 || true"

echo '✅ MinIO buckets and Kafka topic ready.'
