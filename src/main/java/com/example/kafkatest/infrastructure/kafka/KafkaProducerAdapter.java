package com.example.kafkatest.infrastructure.kafka;

import com.example.kafkatest.domain.Message;
import com.example.kafkatest.domain.MessageProducer;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.concurrent.CompletableFuture;

/**
 * Adapter thực hiện gửi message lên Kafka sử dụng KafkaProducer.
 *
 * Adapter này thể hiện phần infrastructure trong kiến trúc clean architecture.
 */
public class KafkaProducerAdapter implements MessageProducer {
    private final KafkaProducer<String, String> producer;
    private final String topic;

    public KafkaProducerAdapter(String bootstrapServers, String topic) {
        this.topic = topic;
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.toString(Integer.MAX_VALUE));
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "1");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "5");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, "16384");

        configureSecurity(props);
        this.producer = new KafkaProducer<>(props);
    }

    /**
     * Cấu hình SSL/mTLS cho ứng dụng dùng Kafka trực tiếp.
     *
     * Partner bên thứ 3 sẽ cần sử dụng truststore chứa CA và keystore chứa certificate của họ.
     */
    private void configureSecurity(Properties props) {
        addProperty(props, CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, "security.protocol");
        addProperty(props, SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, "ssl.truststore.location");
        addProperty(props, SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, "ssl.truststore.password");
        addProperty(props, SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, "ssl.keystore.location");
        addProperty(props, SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, "ssl.keystore.password");
        addProperty(props, SslConfigs.SSL_KEY_PASSWORD_CONFIG, "ssl.key.password");
        addProperty(props, SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG, "ssl.endpoint.identification.algorithm");
    }

    private void addProperty(Properties props, String configName, String systemProperty) {
        String value = System.getProperty(systemProperty);
        if (value != null && !value.isBlank()) {
            props.put(configName, value);
        }
    }

    @Override
    public void send(Message message) {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, message.getKey(), message.getPayload());
        CompletableFuture.runAsync(() -> producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                System.err.printf("[Producer] Failed to send message %s: %s%n", message.getKey(), exception.getMessage());
            }
        }));
    }

    @Override
    public void flush() {
        producer.flush();
    }

    @Override
    public void close() {
        producer.close();
    }
}
