#!/usr/bin/env bash
# Creates the exchange topics once all three brokers are up. Partition count = shard count.
set -euo pipefail

TOPICS_CMD=/opt/kafka/bin/kafka-topics.sh

for topic in orders exec-reports md-updates; do
  for attempt in $(seq 1 60); do
    if "$TOPICS_CMD" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic "$topic" \
        --partitions "$SHARDS" --replication-factor 3 \
        --config min.insync.replicas=2 --config retention.ms=-1 >/dev/null 2>&1; then
      echo "topic $topic ready"
      break
    fi
    if [ "$attempt" -eq 60 ]; then
      echo "could not create $topic" >&2
      exit 1
    fi
    sleep 2
  done
done

# Per-account risk limits: compacted, one partition.
for attempt in $(seq 1 60); do
  if "$TOPICS_CMD" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists --topic risk-limits \
      --partitions 1 --replication-factor 3 \
      --config min.insync.replicas=2 --config cleanup.policy=compact >/dev/null 2>&1; then
    echo "topic risk-limits ready"
    break
  fi
  sleep 2
done

"$TOPICS_CMD" --bootstrap-server "$BOOTSTRAP" --describe
