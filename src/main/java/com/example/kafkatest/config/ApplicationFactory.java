package com.example.kafkatest.config;

import com.example.kafkatest.application.consumer.ConsumerUseCase;
import com.example.kafkatest.application.producer.ProducerUseCase;
import com.example.kafkatest.application.service.TaskProcessorUseCase;
import com.example.kafkatest.domain.MessageProducer;
import com.example.kafkatest.domain.MessageConsumer;
import com.example.kafkatest.domain.TaskHandler;
import com.example.kafkatest.infrastructure.handler.SleepTaskHandler;
import com.example.kafkatest.infrastructure.kafka.KafkaConsumerAdapter;
import com.example.kafkatest.infrastructure.kafka.KafkaProducerAdapter;

/**
 * Factory chịu trách nhiệm khởi tạo các thành phần theo kiến trúc sạch.
 *
 * Ở đây chúng ta tách rời phần application logic khỏi phần infrastructure.
 */
public final class ApplicationFactory {
    private ApplicationFactory() {
    }

    public static ProducerUseCase createProducerUseCase(String bootstrapServers, String topic) {
        MessageProducer producer = new KafkaProducerAdapter(bootstrapServers, topic);
        return new ProducerUseCase(producer);
    }

    public static ConsumerUseCase createConsumerUseCase(String bootstrapServers, String topic, String groupId) {
        MessageConsumer consumer = new KafkaConsumerAdapter(bootstrapServers, topic, groupId);
        return new ConsumerUseCase(consumer);
    }

    public static TaskProcessorUseCase createTaskProcessorUseCase(String bootstrapServers, String topic, String groupId, int workerThreads) {
        MessageConsumer consumer = new KafkaConsumerAdapter(bootstrapServers, topic, groupId);
        TaskHandler handler = new SleepTaskHandler(3);
        return new TaskProcessorUseCase(consumer, handler, workerThreads);
    }
}
