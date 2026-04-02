package com.example.kafkatest.infrastructure.kafka;

import com.example.kafkatest.domain.Message;
import com.example.kafkatest.domain.MessageConsumer;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

/**
 * Adapter tiêu thụ message từ Kafka thông qua KafkaConsumer.
 *
 * Sử dụng manual commit để đảm bảo message chỉ được xác nhận khi xử lý xong.
 */
public class KafkaConsumerAdapter implements MessageConsumer {
    private final KafkaConsumer<String, String> consumer;
    private final String topic;

    public KafkaConsumerAdapter(String bootstrapServers, String topic, String groupId) {
        this.topic = topic;
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500");

        configureSecurity(props);
        this.consumer = new KafkaConsumer<>(props);
    }

    /**
     * Cấu hình SSL/mTLS cho client Kafka.
     *
     * Partner chỉ cần truyền vào các system property SSL tương tự như internal app.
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
    public void subscribe(String topic) {
        consumer.subscribe(Collections.singletonList(topic));
    }

    @Override
    public List<Message> poll() {
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
        List<Message> messages = new ArrayList<>();
        records.forEach(record -> messages.add(new Message(record.key(), record.value())));
        return messages;
    }

    @Override
    public void commitSync() {
        consumer.commitSync();
    }

    @Override
    public void close() {
        consumer.close();
    }
}
