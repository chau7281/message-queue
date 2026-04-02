package com.example.kafkatest.domain;

/**
 * Interface để xử lý một message như một task.
 *
 * Thực thi bên trong service để cô lập logic xử lý task khỏi Kafka adapter.
 */
public interface TaskHandler {
    void handle(Message message);
}
