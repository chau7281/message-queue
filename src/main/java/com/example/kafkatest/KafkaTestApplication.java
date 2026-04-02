package com.example.kafkatest;

import com.example.kafkatest.config.ApplicationFactory;
import com.example.kafkatest.application.consumer.ConsumerUseCase;
import com.example.kafkatest.application.producer.ProducerUseCase;
import com.example.kafkatest.application.service.TaskProcessorUseCase;

/**
 * Entry point của ứng dụng Java.
 *
 * Ứng dụng này chọn một trong các command sau qua đối số dòng lệnh:
 *  - producer: gửi message vào Kafka
 *  - receive: giả lập hệ thống bên ngoài gửi 1 triệu message vào Kafka
 *  - consumer: chạy consumer đơn để in message
 *  - service: chạy service xử lý message bằng nhiều worker
 */
public class KafkaTestApplication {
    public static void main(String[] args) {
        if (args.length == 0) {
            printUsage();
            return;
        }

        String command = args[0].toLowerCase();
        String bootstrapServers = System.getProperty("bootstrap.servers", "localhost:9092");
        String topic = System.getProperty("topic", "test-topic");

        switch (command) {
            case "producer" -> runProducer(bootstrapServers, topic);
            case "receive" -> runReceive(bootstrapServers, topic);
            case "consumer" -> runConsumer(bootstrapServers, topic);
            case "service" -> runService(bootstrapServers, topic);
            default -> printUsage();
        }
    }

    private static void runProducer(String bootstrapServers, String topic) {
        int count = Integer.parseInt(System.getProperty("message.count", "10000"));
        int rate = Integer.parseInt(System.getProperty("message.rate", "1000"));
        ProducerUseCase producerUseCase = ApplicationFactory.createProducerUseCase(bootstrapServers, topic);
        producerUseCase.sendMessages(count, rate);
    }

    private static void runReceive(String bootstrapServers, String topic) {
        int count = Integer.parseInt(System.getProperty("message.count", "1000000"));
        int rate = Integer.parseInt(System.getProperty("message.rate", "1000"));
        ProducerUseCase producerUseCase = ApplicationFactory.createProducerUseCase(bootstrapServers, topic);
        producerUseCase.sendMessages(count, rate);
    }

    private static void runConsumer(String bootstrapServers, String topic) {
        String groupId = System.getProperty("group.id", "kafka-test-consumer");
        ConsumerUseCase consumerUseCase = ApplicationFactory.createConsumerUseCase(bootstrapServers, topic, groupId);
        consumerUseCase.start(topic);
    }

    private static void runService(String bootstrapServers, String topic) {
        String groupId = System.getProperty("group.id", "kafka-service-consumer");
        int workers = Integer.parseInt(System.getProperty("worker.threads", "20"));
        TaskProcessorUseCase taskProcessor = ApplicationFactory.createTaskProcessorUseCase(bootstrapServers, topic, groupId, workers);
        taskProcessor.start(topic);
    }

    private static void printUsage() {
        System.out.println("Usage: java -jar kafka-test.jar <producer|receive|consumer|service> [system properties]");
        System.out.println("Commands:");
        System.out.println("  producer    Send messages into Kafka using a producer");
        System.out.println("  receive     Simulate an external system sending 1,000,000 messages");
        System.out.println("  consumer    Run a simple Kafka consumer");
        System.out.println("  service     Run the Kafka consumer service with task processing");
        System.out.println("Examples:");
        System.out.println("  mvn package && java -cp target/kafka-test-1.0.0.jar com.example.kafkatest.KafkaTestApplication producer");
        System.out.println("  java -Dbootstrap.servers=localhost:9092 -Dtopic=test-topic -Dmessage.count=10000 -Dmessage.rate=1000 com.example.kafkatest.KafkaTestApplication producer");
        System.out.println("  java -Dbootstrap.servers=localhost:9092 -Dtopic=test-topic -Dmessage.count=1000000 -Dmessage.rate=1000 com.example.kafkatest.KafkaTestApplication receive");
        System.out.println("  java -Dbootstrap.servers=localhost:9092 -Dtopic=test-topic -Dgroup.id=test-group com.example.kafkatest.KafkaTestApplication consumer");
        System.out.println("  java -Dbootstrap.servers=localhost:9092 -Dtopic=test-topic -Dgroup.id=service-group -Dworker.threads=50 com.example.kafkatest.KafkaTestApplication service");
    }
}
