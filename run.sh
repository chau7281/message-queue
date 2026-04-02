#!/usr/bin/env bash
set -euo pipefail

# Đặt thư mục gốc của project, để mọi lệnh chạy từ đúng vị trí
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

# Đường dẫn jar của project sau khi build
JAR_FILE="target/kafka-test-1.0.0.jar"
# Kafka bootstrap server mặc định local
BOOTSTRAP_SERVERS="localhost:9092"
# Topic mặc định để gửi/nhận dữ liệu
TOPIC="test-topic"
# GroupId mặc định cho consumer
GROUP_ID="test-group"
# Mặc định số lượng message producer gửi khi test nhanh
MESSAGE_COUNT="10000"
# Tốc độ message giả lập
MESSAGE_RATE="1000"
# Dùng cho kịch bản simulate production gửi 1 triệu message
SERVICE_MESSAGE_COUNT="1000000"
# Số lượng worker thread khi chạy service consumer
WORKER_THREADS="20"
# Docker Compose file cho môi trường Kafka bảo mật
SECURE_COMPOSE_FILE="docker-compose.secure.yml"

# Hiển thị hướng dẫn các lệnh có thể dùng với script
function usage() {
  cat <<EOF
Usage: ./run.sh <command>
Commands:
  up           Start Zookeeper and Kafka with docker compose
  down         Stop services
  build        Build the Java project
  producer     Run the producer
  consumer     Run the consumer
  receive      Simulate an external system sending 1,000,000 messages
  service      Start the Kafka processing service (3s/task)
  test         Start services, build, run service, and send 1,000,000 messages
  secure-up    Start secure Kafka broker with SSL/mTLS
  secure-down  Stop the secure Kafka broker
  secure-setup Create certificates, topics and ACLs for secure mode
  status       Show Docker container status

Examples:
  ./run.sh up
  ./run.sh build
  ./run.sh producer
  ./run.sh consumer
  ./run.sh test
EOF
}

# Build project mỗi lần để tránh chạy jar cũ
function ensure_build() {
  echo "Building Java project..."
  mvn -q package
}

# Khởi tạo Kafka/Zookeeper bằng docker compose file mặc định
function start_services() {
  docker compose up -d
}

# Khởi tạo Kafka/Zookeeper bằng docker compose bảo mật
function start_secure_services() {
  docker compose -f "$SECURE_COMPOSE_FILE" up -d
}

# Dừng các container Compose mặc định
function stop_services() {
  docker compose down
}

# Dừng các container Compose bảo mật
function stop_secure_services() {
  docker compose -f "$SECURE_COMPOSE_FILE" down
}

# Tạo chứng chỉ, topic và ACL cho môi trường secure
function setup_secure_environment() {
  echo "Generating certificates and secure ACLs..."
  (cd security && ./generate-certificates.sh)
  ./security/create-secure-topics-and-acls.sh
}

# Hiển thị trạng thái container của project
function show_status() {
  docker ps -a --filter name=message-queue --format 'table {{.Names}}\t{{.Status}}\t{{.Image}}'
}

# Chạy producer với cấu hình mặc định
function run_producer() {
  ensure_build
  echo "Running producer: $MESSAGE_RATE message/s, $MESSAGE_COUNT messages total"
  java -Dbootstrap.servers="$BOOTSTRAP_SERVERS" \
    -Dtopic="$TOPIC" \
    -Dmessage.count="$MESSAGE_COUNT" \
    -Dmessage.rate="$MESSAGE_RATE" \
    -cp "$JAR_FILE" com.example.kafkatest.KafkaTestApplication producer
}

# Chạy consumer đơn giản để nhận message
function run_consumer() {
  ensure_build
  echo "Running consumer for topic $TOPIC"
  java -Dbootstrap.servers="$BOOTSTRAP_SERVERS" \
    -Dtopic="$TOPIC" \
    -Dgroup.id="$GROUP_ID" \
    -cp "$JAR_FILE" com.example.kafkatest.KafkaTestApplication consumer
}

# Giả lập hệ thống gửi 1 triệu message vào Kafka
function run_receive() {
  ensure_build
  echo "Simulating external system sending $SERVICE_MESSAGE_COUNT messages"
  java -Dbootstrap.servers="$BOOTSTRAP_SERVERS" \
    -Dtopic="$TOPIC" \
    -Dmessage.count="$SERVICE_MESSAGE_COUNT" \
    -Dmessage.rate="$MESSAGE_RATE" \
    -cp "$JAR_FILE" com.example.kafkatest.KafkaTestApplication receive
}

# Chạy service consumer xử lý task thực tế
function run_service() {
  ensure_build
  echo "Starting Kafka service consumer with $WORKER_THREADS worker threads"
  java -Dbootstrap.servers="$BOOTSTRAP_SERVERS" \
    -Dtopic="$TOPIC" \
    -Dgroup.id="$GROUP_ID" \
    -Dworker.threads="$WORKER_THREADS" \
    -cp "$JAR_FILE" com.example.kafkatest.KafkaTestApplication service
}

if [[ $# -lt 1 ]]; then
  usage
  exit 0
fi

case "$1" in
  up)
    start_services
    ;;
  down)
    stop_services
    ;;
  build)
    mvn package
    ;;
  help|--help|-h)
    usage
    ;;
  producer)
    run_producer
    ;;
  receive)
    run_receive
    ;;
  consumer)
    run_consumer
    ;;
  service)
    run_service
    ;;
  test)
    start_services
    ensure_build
    echo "Starting service consumer in background..."
    run_service &
    sleep 3
    run_receive
    wait
    ;;
  secure-up)
    start_secure_services
    ;;
  secure-down)
    stop_secure_services
    ;;
  secure-setup)
    setup_secure_environment
    ;;
  status)
    show_status
    ;;
  *)
    usage
    exit 1
    ;;
esac
