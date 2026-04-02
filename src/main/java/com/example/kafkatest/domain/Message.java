package com.example.kafkatest.domain;

/**
 * Domain object biểu diễn một message đơn giản với key và payload.
 *
 * Tách biệt giữa dữ liệu truyền tải và logic xử lý trong application.
 */
public final class Message {
    private final String key;
    private final String payload;

    public Message(String key, String payload) {
        this.key = key;
        this.payload = payload;
    }

    public String getKey() {
        return key;
    }

    public String getPayload() {
        return payload;
    }
}
