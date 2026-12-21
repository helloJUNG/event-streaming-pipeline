package com.yj.consumer.dlq.service;

import com.yj.consumer.dlq.dto.DlqMessageResponse;
import com.yj.consumer.dlq.dto.DlqReplayResponse;
import com.yj.consumer.dlq.repository.DlqMessageReader;
import com.yj.consumer.kafka.topic.KafkaTopics;
import com.yj.consumer.kafka.util.KafkaHeaderUtils;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Headers;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Service;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
public class DlqService {

    private final DlqMessageReader dlqMessageReader;
    private final KafkaTemplate<String, String> kafkaTemplate;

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

        return kafkaTemplate.send(targetTopic, targetPartition, message.key(), message.value())
                .thenApply(result ->
                        new DlqReplayResponse(message.topic(), message.partition(), message.offset(),
                                result.getRecordMetadata().topic(), result.getRecordMetadata().partition(), result.getRecordMetadata().offset(),
                                message.key(), "REPUBLISHED"));
    }
}