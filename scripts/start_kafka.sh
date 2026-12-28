#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
name=lab7-kafka
image=apache/kafka:4.1.2
if docker container inspect "$name" >/dev/null 2>&1; then
  docker start "$name"
else
  docker volume create lab7-kafka-data
  docker run -d --name "$name"     -p 127.0.0.1:9092:9092     -e KAFKA_NODE_ID=1     -e KAFKA_PROCESS_ROLES=broker,controller     -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093     -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:9092     -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER     -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT     -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093     -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1     -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1     -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1     -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0     -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false     -e KAFKA_LOG_DIRS=/var/lib/kafka/data     -e KAFKA_HEAP_OPTS='-Xms512m -Xmx1024m'     -v lab7-kafka-data:/var/lib/kafka/data     "$image"
fi
for ((i=0;i<60;i++)); do
  if docker exec "$name" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list; then
    docker ps --filter "name=^/$name$"
    exit 0
  fi
  sleep 2
done
docker logs --tail 40 "$name"
exit 1
