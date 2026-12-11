package com.kafka.practice.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

import io.confluent.kafka.schemaregistry.annotations.Schema;

@Schema(value = """
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "KafkaMessage",
  "type": "object",
  "additionalProperties": false,
  "properties": {
    "key": {
      "type": "string",
      "minLength": 1,
      "maxLength": 100
    },
    "value": {
      "type": "string",
      "minLength": 1,
      "maxLength": 5000
    }
  },
  "required": ["key", "value"]
}
""",
    refs = {})
public record KafkaMessage(

		@NotBlank(message = "Kafka message key cannot be empty")
        @Size(max = 100, message = "Kafka key cannot exceed 100 characters")
        String key,

        @NotBlank(message = "Kafka message value cannot be empty")
        @Size(max = 5000, message = "Kafka value cannot exceed 5000 characters")
        String value
) {}