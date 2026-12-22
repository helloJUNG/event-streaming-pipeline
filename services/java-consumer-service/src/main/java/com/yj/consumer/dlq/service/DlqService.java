package com.yj.consumer.dlq.service;

import com.yj.consumer.dlq.dto.DlqMessageResponse;
import com.yj.consumer.dlq.dto.DlqReplayHistoryResponse;
import com.yj.consumer.dlq.dto.DlqReplayResponse;
import com.yj.consumer.dlq.repository.DlqMessageReader;
import com.yj.consumer.kafka.topic.KafkaTopics;
import com.yj.consumer.kafka.util.KafkaHeaderUtils;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Headers;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;

@Service
@Slf4j
public class DlqService {

    private final DlqMessageReader dlqMessageReader;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final DlqReplayHistoryService historyService;
    private final ObjectMapper objectMapper;
    private final Executor historyExecutor;

    public DlqService(DlqMessageReader dlqMessageReader, KafkaTemplate<String, String> kafkaTemplate, DlqReplayHistoryService historyService, ObjectMapper objectMapper, @Qualifier("historyExecutor") Executor historyExecutor) {

        this.dlqMessageReader = dlqMessageReader;
        this.kafkaTemplate = kafkaTemplate;
        this.historyService = historyService;
        this.objectMapper = objectMapper;
        this.historyExecutor = historyExecutor;
    }

    public DlqMessageResponse findMessage(int partition, long offset) {

        ConsumerRecord<String, String> record = dlqMessageReader.findMessage(partition, offset).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "DLQ message not found"));

        return toResponse(record);
    }

    private DlqMessageResponse toResponse(ConsumerRecord<String, String> record) {

        Headers headers = record.headers();

        return new DlqMessageResponse(record.topic(), record.partition(), record.offset(),

                record.key(), record.value(), Instant.ofEpochMilli(record.timestamp()),

                KafkaHeaderUtils.getString(headers, KafkaHeaders.DLT_ORIGINAL_TOPIC),

                KafkaHeaderUtils.getInt(headers, KafkaHeaders.DLT_ORIGINAL_PARTITION),

                KafkaHeaderUtils.getLong(headers, KafkaHeaders.DLT_ORIGINAL_OFFSET),

                KafkaHeaderUtils.getString(headers, KafkaHeaders.DLT_ORIGINAL_CONSUMER_GROUP),

                KafkaHeaderUtils.getString(headers, KafkaHeaders.DLT_EXCEPTION_FQCN),

                KafkaHeaderUtils.getString(headers, KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN),

                KafkaHeaderUtils.getString(headers, KafkaHeaders.DLT_EXCEPTION_MESSAGE));
    }

    public CompletableFuture<DlqReplayResponse> replay(int partition, long offset) {

        DlqMessageResponse message = findMessage(partition, offset);

        String targetTopic = message.originalTopic();
        Integer targetPartition = message.originalPartition();

        if (!KafkaTopics.APP_EVENTS.equals(targetTopic) || targetPartition == null || targetPartition < 0) {

            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid original topic or partition");
        }

        UUID eventId = extractEventId(message.value());

        // Transaction 1 : PENDING 저장
        Long replayId = historyService.create(eventId, message);

        CompletableFuture<SendResult<String, String>> future;

        try {

            future = kafkaTemplate.send(targetTopic, targetPartition, message.key(), message.value());

        } catch (RuntimeException ex) {

            // send() 호출 자체에서 예외 발생
            future = CompletableFuture.failedFuture(ex);
        }

        return future.handleAsync((result, ex) -> {

            if (ex != null) {

                // Transaction 2 : 발행 실패 이력 저장
                historyService.fail(replayId, ex.getMessage());

                throw new CompletionException(ex);
            }

            var metadata = result.getRecordMetadata();

            // Transaction 2 : 발행 성공 이력 저장
            historyService.complete(replayId, metadata.offset());

            return new DlqReplayResponse(message.topic(), message.partition(), message.offset(), metadata.topic(), metadata.partition(), metadata.offset(), message.key(), "REPUBLISHED");

        }, historyExecutor);
    }

    public List<DlqReplayHistoryResponse> findHistory(int partition, long offset) {

        return historyService.findHistory(partition, offset);
    }

    private UUID extractEventId(String value) {

        try {

            var node = objectMapper.readTree(value);

            if (node == null || !node.hasNonNull("id")) {

                return null;
            }

            return UUID.fromString(node.get("id").asText());

        } catch (Exception ex) {

            log.warn("[DLQ][EVENT_ID][EXTRACT_FAIL] message={}", ex.getMessage());

            return null;
        }
    }
}