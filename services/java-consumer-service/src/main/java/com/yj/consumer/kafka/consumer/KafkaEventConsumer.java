package com.yj.consumer.kafka.consumer;

import com.yj.consumer.event.dto.EventMessage;
import com.yj.consumer.event.repository.EventRedisRepository;
import com.yj.consumer.event.service.EventService;
import com.yj.consumer.kafka.topic.KafkaTopics;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import tools.jackson.databind.ObjectMapper;

@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaEventConsumer {

    private final ObjectMapper objectMapper;
    private final EventService eventService;
    private final EventRedisRepository eventRedisRepository;

    @KafkaListener(topics = KafkaTopics.APP_EVENTS)
    public void consume(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {

        log.info("[KAFKA][RECEIVED] topic={}, partition={}, offset={}, key={}", record.topic(), record.partition(), record.offset(), record.key());

        EventMessage event = objectMapper.readValue(record.value(), EventMessage.class);

        boolean processed = false;

        if (event.id() != null && eventRedisRepository.isProcessed(event.id())) {

            log.info("[REDIS][HIT] eventId={}", event.id());

        } else {

            log.info("[REDIS][MISS] eventId={}", event.id());

            processed = eventService.process(event); // DB 처리 및 Commit

            eventRedisRepository.markProcessed(event.id()); // Redis Key 등록
        }

        acknowledgment.acknowledge();  // Kafka ACK

        log.info("[KAFKA][ACK] partition={}, offset={}, eventId={}, processed={}", record.partition(), record.offset(), event.id(), processed);
    }
}