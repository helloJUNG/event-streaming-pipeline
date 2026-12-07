package com.yj.consumer.kafka.consumer;

import com.yj.consumer.event.dto.EventMessage;
import com.yj.consumer.event.service.EventService;
import com.yj.consumer.kafka.topic.KafkaTopics;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.ConstraintViolationException;
import jakarta.validation.Validator;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import tools.jackson.databind.ObjectMapper;

import java.util.Set;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaEventConsumer {

    private final ObjectMapper objectMapper;
    private final Validator validator;
    private final EventService eventService;

    @KafkaListener(topics = KafkaTopics.APP_EVENTS)
    public void consume(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {

        log.info("[KAFKA][RECEIVED] topic={}, partition={}, offset={}, key={}", record.topic(), record.partition(), record.offset(), record.key());

        // 1. JSON 역직렬화
        EventMessage event = objectMapper.readValue(record.value(), EventMessage.class);

        // 2. 유효성 검증
        validate(event);

        // 3. 업무 처리
        eventService.process(event);

        // 4. Offset Commit
        acknowledgment.acknowledge();

        log.info("[KAFKA][COMMIT] partition={}, offset={}, eventId={}", record.partition(), record.offset(), event.id());
    }

    private void validate(EventMessage event) {

        Set<ConstraintViolation<EventMessage>> violations = validator.validate(event);

        if (!violations.isEmpty()) {
            throw new ConstraintViolationException(violations);
        }
    }
}