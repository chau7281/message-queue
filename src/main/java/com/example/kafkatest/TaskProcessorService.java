package com.example.kafkatest;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Ví dụ service Kafka xử lý message bằng ExecutorService.
 *
 * Lớp này không dùng clean architecture nhưng vẫn mô tả quy trình tiêu thụ
 * và xử lý song song.
 */
public class TaskProcessorService {
    public static void run(String bootstrapServers, String topic, String groupId, int workerThreads) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "500");

        ExecutorService executor = Executors.newFixedThreadPool(workerThreads,
                r -> {
                    Thread thread = new Thread(r);
                    thread.setDaemon(false);
                    thread.setName("kafka-processor-" + thread.getId());
                    return thread;
                });

        AtomicLong received = new AtomicLong();
        AtomicLong processed = new AtomicLong();

        System.out.printf("Starting Kafka consumer service with %d worker threads on topic '%s'...%n", workerThreads, topic);

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(topic));

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) {
                    continue;
                }

                long batchCount = records.count();
                long totalReceived = received.addAndGet(batchCount);
                if (totalReceived % 10000 <= batchCount) {
                    System.out.printf("Received %,d messages from Kafka so far.%n", totalReceived);
                }

                for (ConsumerRecord<String, String> record : records) {
                    executor.submit(() -> processRecord(record, processed));
                }
            }
        } catch (Exception ex) {
            System.err.println("Consumer service stopped with error: " + ex.getMessage());
            ex.printStackTrace();
        } finally {
            shutdownExecutor(executor);
            System.out.printf("Processed %,d tasks before shutdown.%n", processed.get());
        }
    }

    private static void processRecord(ConsumerRecord<String, String> record, AtomicLong processed) {
        try {
            // Simulate task processing time: 3 seconds per message
            TimeUnit.SECONDS.sleep(3);
            long total = processed.incrementAndGet();
            if (total % 1000 == 0) {
                System.out.printf("Processed %,d tasks. last offset=%d key=%s%n",
                        total, record.offset(), record.key());
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println("Task interrupted for key=" + record.key());
        }
    }

    private static void shutdownExecutor(ExecutorService executor) {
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
}
