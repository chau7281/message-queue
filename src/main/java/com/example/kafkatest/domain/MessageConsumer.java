package com.example.kafkatest.domain;

import java.util.List;

/**
 * Port giao tiếp để tiêu thụ message từ Kafka.
 *
 * Dùng AutoCloseable để tự động đóng tài nguyên khi sử dụng trong try-with-resources.
 */
public interface MessageConsumer extends AutoCloseable {
    void subscribe(String topic);
    List<Message> poll();
    void commitSync();
    @Override
    void close();
}
