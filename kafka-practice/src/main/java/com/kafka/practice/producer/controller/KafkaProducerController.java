package com.kafka.practice.producer.controller;

import java.util.concurrent.CompletableFuture;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.kafka.practice.dto.KafkaMessage;
import com.kafka.practice.dto.PublishResponse;
import com.kafka.practice.producer.service.KafkaProducerService;

@RestController
@RequestMapping("/v1")
public class KafkaProducerController {

    private final KafkaProducerService kafkaProducerService;

    public KafkaProducerController(KafkaProducerService kafkaProducerService) {
        this.kafkaProducerService = kafkaProducerService;
    }

    @PostMapping("/send")
    public CompletableFuture<ResponseEntity<String>> send(@RequestBody KafkaMessage message) {

        return kafkaProducerService
                .send(message.key(), message.value())
                .thenApply(result ->
                        ResponseEntity.ok("Message sent to Kafka"));
    }
    
    @PostMapping("/kafka-down-save-to-db")
    public ResponseEntity<PublishResponse> kafkaDownSaveToDB(@RequestBody KafkaMessage message) throws Exception {

    	PublishResponse response = kafkaProducerService.kafkaDownSaveToDB(message.key(), message.value());
        
        return new ResponseEntity<PublishResponse>(response, HttpStatus.ACCEPTED);
          
    }
}