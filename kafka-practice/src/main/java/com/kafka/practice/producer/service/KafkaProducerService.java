package com.kafka.practice.producer.service;

import java.util.Set;
import java.util.UUID;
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
import org.springframework.transaction.annotation.Transactional;

import com.kafka.practice.dto.KafkaMessage;
import com.kafka.practice.dto.PublishResponse;
import com.kafka.practice.exception.KafkaPublishException;
import com.kafka.practice.producer.entity.OutboxEvent;
import com.kafka.practice.producer.repository.OutboxEventRepository;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;

@Service
public class KafkaProducerService  {
	
	private static final Logger log =LoggerFactory.getLogger(KafkaProducerService.class);

	private final KafkaDeliveryService deliveryService;
	private final KafkaTemplate<String, String> kafkaTemplate;
	private final OutboxEventRepository repository;
	private final Validator validator;
	
    @Value("${app.kafka.topic}")
    private String topic;

    public KafkaProducerService(KafkaTemplate<String, String> kafkaTemplate, OutboxEventRepository repository, KafkaDeliveryService deliveryService, Validator validator) {
        this.kafkaTemplate = kafkaTemplate;
        this.repository = repository;
        this.deliveryService = deliveryService;
        this.validator = validator;
    }

    //One way of send message to the KAFKA topic
    /**public CompletableFuture<Void> send(String key, String value) {

        return kafkaTemplate.send(topic, key, value)
                .thenAccept(result -> {
                    System.out.println("Message sent successfully. Offset: "+ result.getRecordMetadata().offset());
                });
    }*/
    
    
    
    // Other wayYes, we need to add below Confluent JSON Schema + Schema Registry as well. 
    // This method show how to handle the exception 
    public CompletableFuture<SendResult<String, String>> send(String key, String value) {

        try {
        	
        	Set<ConstraintViolation<KafkaMessage>> violations = validator.validate(new KafkaMessage(key, value));

            if (!violations.isEmpty()) {

                violations.forEach(violation ->
                        log.error("Kafka validation failed: {}",
                                violation.getMessage()));

                throw new ConstraintViolationException(violations);
            }
        	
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
            // saveFailedMessage(key, value, exception);
            // this useful for throwing an exception
            throw new KafkaPublishException("Kafka producer is currently unavailable",exception);
        }
        
        
    }
    
    @Transactional
    public OutboxEvent saveFailedMessage(String key, String value, Exception ex) {

        OutboxEvent event = new OutboxEvent();

        event.setEventId(key);
        event.setMessageKey(key);
        event.setMessageValue(value);
        event.setTopic(topic);
        event.setStatus("PENDING");

        repository.save(event);

        return event;
    }

	public PublishResponse kafkaDownSaveToDB(String key, String value) throws Exception {


        try {
        	deliveryService.publish(topic, key, value);
            
           return new PublishResponse(key, "ACCEPTED", "Message send to Kafka successfully");

            
        } catch (KafkaException exception) {

            log.error(
                    "Kafka producer failed before completing send. Topic: {}",
                    topic,
                    exception
            );
            OutboxEvent event = saveFailedMessage(key, value, exception);
            
            return new PublishResponse(key, event.getStatus(), "Kafka is down, Message saved in DB");
        }
        
        
    
	}
}
