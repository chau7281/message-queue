# message-queue

## Production deployment

Use a 3-broker Kafka cluster with durable storage and replication:

```bash
docker compose -f docker-compose.prod.yml up -d
```

Kafka bootstrap servers for production:

```text
localhost:29092,localhost:29093,localhost:29094
```

Recommended settings:
- `acks=all`
- `enable.idempotence=true`
- `min.insync.replicas=2`
- `default.replication.factor=3`
- `auto.create.topics.enable=true` with `num.partitions=20`
- `unclean.leader.election.enable=false`

Example producer command:

```bash
java -Dbootstrap.servers=localhost:29092,localhost:29093,localhost:29094 \
  -Dtopic=test-topic \
  -Dmessage.count=1000000 \
  -Dmessage.rate=1000 \
  -cp target/kafka-test-1.0.0.jar com.example.kafkatest.KafkaTestApplication receive
```

Example service command:

```bash
java -Dbootstrap.servers=localhost:29092,localhost:29093,localhost:29094 \
  -Dtopic=test-topic \
  -Dgroup.id=service-group \
  -Dworker.threads=50 \
  -cp target/kafka-test-1.0.0.jar com.example.kafkatest.KafkaTestApplication service
```

## Secure broker with TLS / mutual auth

This project now supports direct Kafka access for third-party partners using mTLS + ACL.
No REST API proxy is required: partners connect directly to Kafka over SSL, authenticate with a client certificate, and can only access allowed topics.

Generate local certificates first:

```bash
cd /workspaces/message-queue/security
./generate-certificates.sh
```

Start secure Kafka with mutual TLS and ACL enforcement:

```bash
docker compose -f docker-compose.secure.yml up -d
```

Create secure topics and grant ACLs for internal client / partner:

```bash
./security/create-secure-topics-and-acls.sh
```

Run producer with encrypted, authenticated client connection:

```bash
java -Dbootstrap.servers=localhost:9093 \
  -Dtopic=test-topic \
  -Dmessage.count=1000000 \
  -Dmessage.rate=1000 \
  -Dsecurity.protocol=SSL \
  -Dssl.truststore.location=security/client.truststore.jks \
  -Dssl.truststore.password=changeit \
  -Dssl.keystore.location=security/client.keystore.jks \
  -Dssl.keystore.password=changeit \
  -Dssl.key.password=changeit \
  -Dssl.endpoint.identification.algorithm= \
  -cp target/kafka-test-1.0.0.jar com.example.kafkatest.KafkaTestApplication receive
```

Run service consumer with mutual TLS:

```bash
java -Dbootstrap.servers=localhost:9093 \
  -Dtopic=test-topic \
  -Dgroup.id=service-group \
  -Dworker.threads=50 \
  -Dsecurity.protocol=SSL \
  -Dssl.truststore.location=security/client.truststore.jks \
  -Dssl.truststore.password=changeit \
  -Dssl.keystore.location=security/client.keystore.jks \
  -Dssl.keystore.password=changeit \
  -Dssl.key.password=changeit \
  -Dssl.endpoint.identification.algorithm= \
  -cp target/kafka-test-1.0.0.jar com.example.kafkatest.KafkaTestApplication service
```

### Partner integration

Third-party partners should use the `partner` certificate produced by `security/generate-certificates.sh`.

Example partner producer command:

```bash
java -Dbootstrap.servers=localhost:9093 \
  -Dtopic=partner-events \
  -Dmessage.count=1000 \
  -Dmessage.rate=100 \
  -Dsecurity.protocol=SSL \
  -Dssl.truststore.location=security/partner.truststore.jks \
  -Dssl.truststore.password=changeit \
  -Dssl.keystore.location=security/partner.keystore.jks \
  -Dssl.keystore.password=changeit \
  -Dssl.key.password=changeit \
  -Dssl.endpoint.identification.algorithm= \
  -cp target/kafka-test-1.0.0.jar com.example.kafkatest.KafkaTestApplication producer
```

Partner access is limited by ACLs:

- `User:CN=partner` only has Read/Write/Describe on `partner-events`
- internal app `User:CN=client` has ACLs on both `test-topic` and `partner-events`
- broker verifies both client and partner certificates with the same CA

If you want a production-ready host name, set `KAFKA_ADVERTISED_LISTENERS` to the real broker host and use `ssl.endpoint.identification.algorithm=https`.
