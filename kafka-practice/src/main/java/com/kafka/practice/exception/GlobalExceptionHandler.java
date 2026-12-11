package com.kafka.practice.exception;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import jakarta.validation.ConstraintViolationException;

import java.util.Map;
import java.util.stream.Collectors;

@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(KafkaPublishException.class)
    public ResponseEntity<Map<String, String>> handleKafkaException(KafkaPublishException exception) {

        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
        				     .body(Map.of(
        				    		 		"status", "FAILED",
        				    		 		//"message", "Message could not be delivered to Kafka"
        				    		 		"message", exception.getMessage()
        				    		 	));
    }
    
    @ExceptionHandler(ConstraintViolationException.class)
    public ResponseEntity<Map<String, Object>> handleValidation(ConstraintViolationException exception) {

        String errors = exception.getConstraintViolations()
                .stream()
                .map(violation -> violation.getMessage())
                .collect(Collectors.joining(", "));

        return ResponseEntity
                .status(HttpStatus.BAD_REQUEST)
                .body(Map.of(
                        "status", 400,
                        "error", "Validation Failed",
                        "message", errors
                ));
    }
}