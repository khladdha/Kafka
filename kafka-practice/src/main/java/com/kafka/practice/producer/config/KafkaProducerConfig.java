package com.kafka.practice.producer.config;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import com.kafka.practice.exception.KafkaPublishException;

@Service
public class KafkaProducerConfig  {
	
	private static final Logger log =LoggerFactory.getLogger(KafkaProducerConfig.class);

	private final KafkaTemplate<String, String> kafkaTemplate;
	
    @Value("${app.kafka.topic}")
    private String topic;

    public KafkaProducerConfig(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    //One way of send message to the KAFKA topic
    /**public CompletableFuture<Void> send(String key, String value) {

        return kafkaTemplate.send(topic, key, value)
                .thenAccept(result -> {
                    System.out.println("Message sent successfully. Offset: "+ result.getRecordMetadata().offset());
                });
    }*/
    
    // Other way
    public CompletableFuture<SendResult<String, String>> send(String key, String value) {

        try {
            CompletableFuture<SendResult<String, String>> future = kafkaTemplate.send(topic, key, value);

            return future.handle((result, exception) -> {

                // Kafka message publishing failed
                if (exception != null) {

                    log.error("Failed to publish message to Kafka. Topic: {}", topic,exception);

                    throw new CompletionException(new KafkaPublishException("Unable to publish message to Kafka",exception));
                }

                // Kafka message publishing succeeded
                RecordMetadata metadata = result.getRecordMetadata();

                log.info(
                        "Message published successfully. Topic: {}, Partition: {}, Offset: {}",
                        metadata.topic(),
                        metadata.partition(),
                        metadata.offset()
                );

                return result;
            });

        } catch (KafkaException exception) {

            log.error(
                    "Kafka producer failed before completing send. Topic: {}",
                    topic,
                    exception
            );

            throw new KafkaPublishException("Kafka producer is currently unavailable",exception);
        }
    }
}
