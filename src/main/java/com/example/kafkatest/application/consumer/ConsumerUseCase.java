package com.example.kafkatest.application.consumer;

import com.example.kafkatest.domain.Message;
import com.example.kafkatest.domain.MessageConsumer;

import java.util.List;

/**
 * Use case cho consumer tiêu thụ dữ liệu từ Kafka và in ra log.
 *
 * Sử dụng manual commit để chỉ xác nhận offset khi message đã được xử lý.
 */
public class ConsumerUseCase {
    private final MessageConsumer consumer;

    public ConsumerUseCase(MessageConsumer consumer) {
        this.consumer = consumer;
    }

    public void start(String topic) {
        try (MessageConsumer ignored = consumer) {
            consumer.subscribe(topic);
            System.out.println("[ConsumerUseCase] Consumer subscribed and running.");

            while (true) {
                List<Message> messages = consumer.poll();
                if (messages.isEmpty()) {
                    continue;
                }

                System.out.printf("[ConsumerUseCase] Received %d messages.%n", messages.size());
                try {
                    messages.forEach(this::printMessage);
                    consumer.commitSync();
                } catch (Exception ex) {
                    System.err.println("[ConsumerUseCase] Processing failed, not committing offsets: " + ex.getMessage());
                    break;
                }
            }
        }
    }

    private void printMessage(Message message) {
        System.out.printf("[ConsumerUseCase] key=%s payload=%s%n", message.getKey(), message.getPayload());
    }
}
