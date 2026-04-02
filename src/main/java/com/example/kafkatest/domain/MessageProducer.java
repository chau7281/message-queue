package com.example.kafkatest.domain;

/**
 * Port giao tiếp từ layer application xuống layer infrastructure để gửi message.
 *
 * Interface này cho phép thay đổi adapter Kafka mà không ảnh hưởng tới business logic.
 */
public interface MessageProducer {
    void send(Message message);
    void flush();
    void close();
}
