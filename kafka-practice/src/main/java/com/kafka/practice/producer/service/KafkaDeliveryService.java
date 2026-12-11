package com.kafka.practice.producer.service;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;

@Service
public class KafkaDeliveryService {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public KafkaDeliveryService(
            KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @CircuitBreaker(name = "kafkaPublisher")
    public void publish(String topic, String key, String value) throws Exception {

        // Wait synchronously for Kafka acknowledgement
        kafkaTemplate.send(topic, key, value).get();
    }
}
