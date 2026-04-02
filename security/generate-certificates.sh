#!/usr/bin/env bash
set -euo pipefail

# Script tạo cặp chứng chỉ SSL/TLS để sử dụng cho Kafka và client.
# Mục tiêu: cung cấp lưu trữ keystore/truststore cho mô hình mutual TLS.
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

PASSWORD="changeit"
CA_ALIAS="ca"
CA_STORE="ca.jks"
CA_CERT="ca-cert.pem"

# Tạo thư mục chứa chứng chỉ, nếu chưa tồn tại.
mkdir -p .

# Nếu CA đã được tạo, chỉ bỏ qua bước tạo CA.
if [[ ! -f "$CA_STORE" ]]; then
  # Tạo CA tự ký để ký các certificate khác.
  keytool -genkeypair \
    -alias "$CA_ALIAS" \
    -dname "CN=Kafka-CA,OU=Security,O=Example,L=Hanoi,ST=VN,C=VN" \
    -keyalg RSA \
    -keysize 2048 \
    -validity 3650 \
    -keystore "$CA_STORE" \
    -storepass "$PASSWORD" \
    -keypass "$PASSWORD" \
    -ext BC:ca:true \
    -storetype JKS

  # Xuất CA certificate để import vào truststore của client và broker.
  keytool -exportcert \
    -alias "$CA_ALIAS" \
    -keystore "$CA_STORE" \
    -storepass "$PASSWORD" \
    -file "$CA_CERT" \
    -rfc
else
  echo "CA keystore already exists, reusing existing CA."
fi

# Hàm tạo certificate cho tên định danh (kafka hoặc client)
create_certificate() {
  local name="$1"
  local keystore="${name}.keystore.jks"
  local csr="${name}.csr"
  local cert="${name}.cert.pem"
  local truststore="${name}.truststore.jks"

  # Tạo keypair và keystore cho entity
  keytool -genkeypair \
    -alias "$name" \
    -dname "CN=$name,OU=Kafka,O=Example,L=Hanoi,ST=VN,C=VN" \
    -keyalg RSA \
    -keysize 2048 \
    -validity 3650 \
    -keystore "$keystore" \
    -storepass "$PASSWORD" \
    -keypass "$PASSWORD" \
    -ext san=dns:$name,dns:localhost,ip:127.0.0.1 \
    -storetype JKS

  # Tạo CSR để CA ký
  keytool -certreq \
    -alias "$name" \
    -keystore "$keystore" \
    -storepass "$PASSWORD" \
    -file "$csr"

  # CA ký certificate cho entity
  keytool -gencert \
    -alias "$CA_ALIAS" \
    -keystore "$CA_STORE" \
    -storepass "$PASSWORD" \
    -infile "$csr" \
    -outfile "$cert" \
    -validity 3650 \
    -rfc \
    -ext san=dns:$name,dns:localhost,ip:127.0.0.1

  # Nhập chứng chỉ CA vào keystore của entity
  keytool -importcert \
    -alias "$CA_ALIAS" \
    -file "$CA_CERT" \
    -keystore "$keystore" \
    -storepass "$PASSWORD" \
    -noprompt

  # Nhập chứng chỉ entity vào keystore để hoàn tất chain
  keytool -importcert \
    -alias "$name" \
    -file "$cert" \
    -keystore "$keystore" \
    -storepass "$PASSWORD"

  # Tạo truststore chỉ chứa CA, dùng để kiểm tra certificate đối diện
  keytool -importcert \
    -alias "$CA_ALIAS" \
    -file "$CA_CERT" \
    -keystore "$truststore" \
    -storepass "$PASSWORD" \
    -noprompt
}

# Tạo chứng chỉ cho broker Kafka và ứng dụng nội bộ
create_certificate kafka
create_certificate client
# Tạo chứng chỉ riêng cho đối tác bên thứ 3, dùng để kết nối trực tiếp bằng SSL/mTLS
create_certificate partner

echo "Certificates generated in $ROOT_DIR"
