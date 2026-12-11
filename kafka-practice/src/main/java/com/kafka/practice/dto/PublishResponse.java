package com.kafka.practice.dto;

public record PublishResponse(
        String eventId,
        String status,
        String message
) {}
