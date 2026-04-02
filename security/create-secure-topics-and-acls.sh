#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/.."
cd "$ROOT_DIR"

COMPOSE_FILE="docker-compose.secure.yml"

# Topic cố định cho test và topic riêng cho partner.
TEST_TOPIC="test-topic"
PARTNER_TOPIC="partner-events"

function run_kafka_tool() {
  docker compose -f "$COMPOSE_FILE" exec -T kafka "$@"
}

echo "Creating secure Kafka topics and ACLs..."

# Tạo topic hand-made, vì auto-create chủ đề đã bị vô hiệu hóa.
run_kafka_tool kafka-topics --create --topic "$TEST_TOPIC" --partitions 1 --replication-factor 1 --if-not-exists --zookeeper zookeeper:2181
run_kafka_tool kafka-topics --create --topic "$PARTNER_TOPIC" --partitions 1 --replication-factor 1 --if-not-exists --zookeeper zookeeper:2181

# ACL cho internal client được phép đọc/ghi mô tả cả hai topic.
run_kafka_tool kafka-acls --authorizer-properties zookeeper.connect=zookeeper:2181 --add --allow-principal User:CN=client --operation All --topic "$TEST_TOPIC"
run_kafka_tool kafka-acls --authorizer-properties zookeeper.connect=zookeeper:2181 --add --allow-principal User:CN=client --operation All --topic "$PARTNER_TOPIC"
run_kafka_tool kafka-acls --authorizer-properties zookeeper.connect=zookeeper:2181 --add --allow-principal User:CN=client --operation Describe --cluster

# ACL dành riêng cho partner bên thứ 3 chỉ được phép gửi/đọc topic partner-events.
run_kafka_tool kafka-acls --authorizer-properties zookeeper.connect=zookeeper:2181 --add --allow-principal User:CN=partner --operation Write --topic "$PARTNER_TOPIC"
run_kafka_tool kafka-acls --authorizer-properties zookeeper.connect=zookeeper:2181 --add --allow-principal User:CN=partner --operation Read --topic "$PARTNER_TOPIC"
run_kafka_tool kafka-acls --authorizer-properties zookeeper.connect=zookeeper:2181 --add --allow-principal User:CN=partner --operation Describe --topic "$PARTNER_TOPIC"
run_kafka_tool kafka-acls --authorizer-properties zookeeper.connect=zookeeper:2181 --add --allow-principal User:CN=partner --operation Describe --cluster

echo "Secure topic and ACL setup completed."
