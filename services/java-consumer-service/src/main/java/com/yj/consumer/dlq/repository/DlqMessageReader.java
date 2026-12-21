package com.yj.consumer.dlq.repository;

import com.yj.consumer.kafka.topic.KafkaTopics;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Repository;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

@Repository
@RequiredArgsConstructor
public class DlqMessageReader {

    private final ConsumerFactory<String, String> consumerFactory;

    private static final Duration POLL_TIMEOUT = Duration.ofSeconds(1);

    private static final Duration READ_TIMEOUT = Duration.ofSeconds(5);

    private static final String GROUP_ID = "dlq-reader";

    public Optional<ConsumerRecord<String, String>> findMessage(int partition, long offset) {

        TopicPartition topicPartition = new TopicPartition(KafkaTopics.APP_EVENTS_DLQ, partition);

        try (Consumer<String, String> consumer = consumerFactory.createConsumer(GROUP_ID)) {

            consumer.assign(List.of(topicPartition));

            long beginningOffset = consumer.beginningOffsets(List.of(topicPartition)).get(topicPartition);

            long endOffset = consumer.endOffsets(List.of(topicPartition)).get(topicPartition);

            if (offset < beginningOffset || offset >= endOffset) {
                return Optional.empty();
            }

            consumer.seek(topicPartition, offset);

            long deadline = System.nanoTime() + READ_TIMEOUT.toNanos();

            while (System.nanoTime() < deadline) {

                ConsumerRecords<String, String> records = consumer.poll(POLL_TIMEOUT);

                for (ConsumerRecord<String, String> record : records) {

                    if (record.offset() == offset) {
                        return Optional.of(record);
                    }

                    if (record.offset() > offset) {
                        return Optional.empty();
                    }
                }
            }

            return Optional.empty();
        }
    }
}