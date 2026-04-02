package com.example.kafkatest;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * Ví dụ khởi tạo KafkaProducer trực tiếp mà không thông qua clean architecture.
 *
 * Phần này giữ lại như minh họa trước khi tách thành MessageProducer và ProducerUseCase.
 */
public class ProducerApp {
    public static void run(String bootstrapServers, String topic, int messageCount, int messagesPerSecond) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "5");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, "16384");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            long intervalNanos = 1_000_000_000L / Math.max(messagesPerSecond, 1);
            long nextSendTime = System.nanoTime();

            for (int i = 1; i <= messageCount; i++) {
                String key = "key-" + i;
                String value = "message-" + i + "@" + Instant.now();
                ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, value);

                producer.send(record, (RecordMetadata metadata, Exception exception) -> {
                    if (exception != null) {
                        System.err.println("Failed to send message " + key + ": " + exception.getMessage());
                    }
                });

                if (i % 1000 == 0 || i == messageCount) {
                    producer.flush();
                    System.out.printf("Sent %d/%d messages to topic '%s'%n", i, messageCount, topic);
                }

                nextSendTime += intervalNanos;
                long sleepNanos = nextSendTime - System.nanoTime();
                if (sleepNanos > 0) {
                    TimeUnit.NANOSECONDS.sleep(sleepNanos);
                }
            }

            System.out.println("Producer finished sending messages.");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println("Producer interrupted: " + e.getMessage());
        }
    }
}
