package com.example.kafkatest.application.producer;

import com.example.kafkatest.domain.Message;
import com.example.kafkatest.domain.MessageProducer;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

/**
 * Use case cho phép gửi một lượng message vào Kafka theo tỷ lệ cố định.
 *
 * Lớp này tách riêng logic gửi dữ liệu khỏi chi tiết kết nối Kafka.
 */
public class ProducerUseCase {
    private final MessageProducer producer;

    public ProducerUseCase(MessageProducer producer) {
        this.producer = producer;
    }

    public void sendMessages(int count, int ratePerSecond) {
        long intervalNanos = 1_000_000_000L / Math.max(ratePerSecond, 1);
        long nextSendTime = System.nanoTime();

        for (int index = 1; index <= count; index++) {
            Message message = new Message("key-" + index, "message-" + index + "@" + Instant.now());
            producer.send(message);

            if (index % 1000 == 0 || index == count) {
                producer.flush();
                System.out.printf("[ProducerUseCase] Sent %d/%d messages%n", index, count);
            }

            nextSendTime += intervalNanos;
            long sleepNanos = nextSendTime - System.nanoTime();
            if (sleepNanos > 0) {
                try {
                    TimeUnit.NANOSECONDS.sleep(sleepNanos);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    System.err.println("[ProducerUseCase] Producer interrupted");
                    break;
                }
            }
        }

        producer.flush();
        producer.close();
        System.out.println("[ProducerUseCase] Producer finished sending messages.");
    }
}
