package com.kafka.practice.consumer.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.kafka.practice.dto.KafkaMessage;

@Service
public class KafkaConsumerServiceAnalytics {

	/**
	 * Different groupId and same consumer.group-id - message will be received by all the class that implement the groupId
	 * 
	 * No groupId and same consumer.group-id - message will be received any one class not the multiple class
	 * */
    //@KafkaListener( topics = "${app.kafka.topic}", groupId = "consumer-group-B")
    public void consume(ConsumerRecord<String, String> record) throws Exception {
    	try {
    		
    	
        String kafkaKey = record.key();

        String message = record.value();
        //KafkaMessage message = record.value();

        System.out.println("========== Kafka Message Received - ** ANALYTICS **  ==========");

        System.out.println("Kafka Record Key: " + kafkaKey);

        System.out.println("Payload Key: " + kafkaKey);

        System.out.println("Message: " +message);
        //System.out.println("Message: " +message.value());

        System.out.println("Topic: " + record.topic());

        System.out.println("Partition: " + record.partition());

        System.out.println("Offset: " + record.offset());

        System.out.println("============================================");
    	}catch(Exception ex) {
    		throw new Exception();
    	}
    }
}
