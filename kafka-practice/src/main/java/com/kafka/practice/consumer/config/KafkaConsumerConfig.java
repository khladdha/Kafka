package com.kafka.practice.consumer.config;


import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.util.backoff.FixedBackOff;
import org.apache.kafka.common.TopicPartition;

@Configuration
public class KafkaConsumerConfig {
	private static final Logger log = LoggerFactory.getLogger(KafkaConsumerConfig.class);

	
	  @Bean
	    public DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(KafkaTemplate<String, String> kafkaTemplate, @Value("${app.kafka.dlt-topic}") String dltTopic) {

		  DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
	                kafkaTemplate,
	                (record, exception) ->
	                        new TopicPartition(dltTopic, record.partition())
	        );
	        // Do not treat a failed DLT publish as successful recovery.
	        recoverer.setFailIfSendResultIsError(true);
	        return recoverer;
	    }
   /** @Bean
    public DefaultErrorHandler kafkaErrorHandler() {

        // Wait 2 seconds between retries.
        // Retry 3 times after the original attempt.
        FixedBackOff backOff = new FixedBackOff(2000L, 3L);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(backOff);

        // Don't retry permanent validation errors.
        errorHandler.addNotRetryableExceptions( IllegalArgumentException.class );

        // Log every failed delivery and the final outcome.
        errorHandler.setRetryListeners(new RetryListener() {

            @Override
            public void failedDelivery( ConsumerRecord<?, ?> record, Exception exception, int deliveryAttempt) {

            	log.error("Kafka message processing failed. topic={}, partition={}, offset={}, key={}, attempt={}",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    record.key(),
                    deliveryAttempt,
                    exception
                );
            }

            @Override
            public void recovered( ConsumerRecord<?, ?> record, Exception exception) {

                log.info(
                    "Kafka message recovered after retries. " +
                    "topic={}, partition={}, offset={}",
                    record.topic(),
                    record.partition(),
                    record.offset()
                );
            }

            @Override
            public void recoveryFailed( ConsumerRecord<?, ?> record, Exception original, Exception failure) {

                log.error(
                    "Kafka message recovery failed. " +
                    "topic={}, partition={}, offset={}",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    failure
                );
            }
        });

        return errorHandler;
    }*/
	  
	  @Bean
	    public DefaultErrorHandler kafkaErrorHandler(DeadLetterPublishingRecoverer recoverer) {

	        // Retry 2 times, waiting 1 second between attempts
	        FixedBackOff backOff = new FixedBackOff(1000L, 2L);

	        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);
	     // Do not retry validation errors.
	        errorHandler.addNotRetryableExceptions(IllegalArgumentException.class );
	        
	        return errorHandler;
	    }
	  
	  @Bean(name = "dltKafkaListenerContainerFactory")
	    public ConcurrentKafkaListenerContainerFactory<String, String> dltKafkaListenerContainerFactory( ConsumerFactory<String, String> consumerFactory, 
	    		DefaultErrorHandler kafkaErrorHandler) {

	        ConcurrentKafkaListenerContainerFactory<String, String> factory = new ConcurrentKafkaListenerContainerFactory<>();

	        factory.setConsumerFactory(consumerFactory);

	        factory.setCommonErrorHandler(kafkaErrorHandler);

	        return factory;
	    }
	  
	
}

