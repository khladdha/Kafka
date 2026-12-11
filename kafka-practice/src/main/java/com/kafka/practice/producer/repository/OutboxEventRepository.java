package com.kafka.practice.producer.repository;

import org.springframework.data.jpa.repository.JpaRepository;

import com.kafka.practice.producer.entity.OutboxEvent;

import java.time.LocalDateTime;
import java.util.List;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {

    List<OutboxEvent> findTop50ByStatusAndNextAttemptAtLessThanEqualOrderByCreatedAtAsc(String status, LocalDateTime currentTime);
}
