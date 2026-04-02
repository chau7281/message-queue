package com.example.kafkatest.application.service;

import com.example.kafkatest.domain.Message;
import com.example.kafkatest.domain.MessageConsumer;
import com.example.kafkatest.domain.TaskHandler;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Use case cho service Kafka có khả năng xử lý message theo batch và multi-thread.
 *
 * Lớp này nhận message từ broker, gửi chúng vào ExecutorService,
 * chờ tất cả các task hoàn tất rồi commit offset bằng commitSync().
 */
public class TaskProcessorUseCase {
    private final MessageConsumer consumer;
    private final TaskHandler handler;
    private final int workerThreads;

    public TaskProcessorUseCase(MessageConsumer consumer, TaskHandler handler, int workerThreads) {
        this.consumer = consumer;
        this.handler = handler;
        this.workerThreads = workerThreads;
    }

    public void start(String topic) {
        ExecutorService executor = Executors.newFixedThreadPool(workerThreads);
        AtomicLong received = new AtomicLong();
        AtomicLong processed = new AtomicLong();

        System.out.printf("[TaskProcessorUseCase] Starting service with %d workers.%n", workerThreads);

        try (MessageConsumer ignored = consumer) {
            consumer.subscribe(topic);

            while (true) {
                List<Message> messages = consumer.poll();
                if (messages.isEmpty()) {
                    continue;
                }

                long count = messages.size();
                long total = received.addAndGet(count);
                if (total % 10000L < count) {
                    System.out.printf("[TaskProcessorUseCase] Received %,d messages total.%n", total);
                }

                List<Future<?>> futures = new ArrayList<>();
                for (Message message : messages) {
                    futures.add(executor.submit(() -> processMessage(message, processed)));
                }

                try {
                    for (Future<?> future : futures) {
                        future.get();
                    }
                    consumer.commitSync();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    System.err.println("[TaskProcessorUseCase] Service interrupted during processing");
                    break;
                } catch (ExecutionException e) {
                    System.err.println("[TaskProcessorUseCase] Processing failed, not committing offsets: " + e.getCause());
                    break;
                }
            }
        } finally {
            shutdownExecutor(executor);
            System.out.printf("[TaskProcessorUseCase] Processed %,d tasks before shutdown.%n", processed.get());
        }
    }

    private void processMessage(Message message, AtomicLong processed) {
        handler.handle(message);
        long total = processed.incrementAndGet();
        if (total % 1000 == 0) {
            System.out.printf("[TaskProcessorUseCase] Completed %,d tasks.%n", total);
        }
    }

    private void shutdownExecutor(ExecutorService executor) {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    // Phương thức không sử dụng, giữ lại để duy trì cấu trúc lớp hiện có.
    private String consumerTopic() {
        return null;
    }
}
