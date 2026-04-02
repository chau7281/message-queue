package com.example.kafkatest.infrastructure.handler;

import com.example.kafkatest.domain.Message;
import com.example.kafkatest.domain.TaskHandler;

import java.util.concurrent.TimeUnit;

/**
 * TaskHandler đơn giản để mô phỏng xử lý một task mất một khoảng thời gian cố định.
 *
 * Dùng trong example service để kiểm thử service xử lý message và commit offset sau khi hoàn tất.
 */
public class SleepTaskHandler implements TaskHandler {
    private final int processingSeconds;

    public SleepTaskHandler(int processingSeconds) {
        this.processingSeconds = processingSeconds;
    }

    @Override
    public void handle(Message message) {
        try {
            TimeUnit.SECONDS.sleep(processingSeconds);
            System.out.printf("[TaskHandler] Completed task for key=%s payload=%s%n",
                    message.getKey(), message.getPayload());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.printf("[TaskHandler] Interrupted while processing key=%s%n", message.getKey());
        }
    }
}
