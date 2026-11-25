package com.yj.api_service.event.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.yj.api_service.event.dto.EventRequest;
import com.yj.api_service.kafka.topic.KafkaTopics;
import com.yj.api_service.kafka.topic.producer.KafkaEventProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
public class EventService {

    private final KafkaEventProducer producer;
    private final ObjectMapper objectMapper;

    public CompletableFuture<String> publish(EventRequest request) {

        String eventId = UUID.randomUUID().toString();

        // Kafka Message Key 추출
        Object orderId = request.payload().get("orderId");

        if (orderId == null) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("orderId is required")
            );
        }

        String messageKey = orderId.toString();

        Map<String, Object> event = Map.of(
                "id", eventId,
                "ts", Instant.now().toString(),
                "type", request.type(),
                "payload", request.payload()
        );

        String message;

        try {
            message = objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            return CompletableFuture.failedFuture(e);
        }

        return producer.send(
                KafkaTopics.APP_EVENTS,
                messageKey,
                message
        ).thenApply(result -> eventId);
    }

}
