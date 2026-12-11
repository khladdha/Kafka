package com.kafka.practice.producer.service;



import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import com.kafka.practice.producer.entity.OutboxEvent;
import com.kafka.practice.producer.repository.OutboxEventRepository;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;

import java.time.LocalDateTime;
import java.util.List;

@Service
public class OutboxPublisherService {

    private static final Logger log =
            LoggerFactory.getLogger(OutboxPublisherService.class);

    private final OutboxEventRepository repository;
    private final KafkaDeliveryService deliveryService;

    public OutboxPublisherService(OutboxEventRepository repository, KafkaDeliveryService deliveryService) {

        this.repository = repository;
        this.deliveryService = deliveryService;
    }

    @Scheduled(fixedDelay = 5000)
    public void retryPendingMessages() {

        List<OutboxEvent> events = repository.findTop50ByStatusAndNextAttemptAtLessThanEqualOrderByCreatedAtAsc("PENDING",LocalDateTime.now());

        for (OutboxEvent event : events) {

            try {
                // Try publishing pending message to Kafka
                deliveryService.publish(event.getTopic(), event.getMessageKey(), event.getMessageValue());

                // Kafka acknowledged the message
                event.setStatus("SENT");
                event.setLastError(null);

                log.info("Message published. eventId={}", event.getEventId());

            } catch (CallNotPermittedException ex) {

                // Circuit breaker is OPEN.
                // Don't keep trying until it permits calls again.
                event.setNextAttemptAt(LocalDateTime.now().plusSeconds(30));

                log.warn("Kafka circuit breaker is OPEN. eventId={}",event.getEventId());

            } catch (Exception ex) {

                event.setRetryCount(event.getRetryCount() + 1);
                event.setLastError(ex.getMessage());

                if (event.getRetryCount() >= 10) {

                    event.setStatus("FAILED");

                    log.error("Maximum retries reached. eventId={}",
                            event.getEventId(), ex);

                } else {

                    // Exponential backoff: 2, 4, 8, 16... seconds
                    long delay = Math.min(300,(long) Math.pow(2, event.getRetryCount()));

                    event.setNextAttemptAt(LocalDateTime.now().plusSeconds(delay));

                    log.warn("Kafka publish failed. eventId={}, retry={}",
                            event.getEventId(),
                            event.getRetryCount(),
                            ex);
                }
            }

            repository.save(event);
        }
    }
}
