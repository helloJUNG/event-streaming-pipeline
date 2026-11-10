package com.yj.api_service.kafka.topic.producer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

@RequiredArgsConstructor
@Component
@Slf4j
public class KafkaEventProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public CompletableFuture<SendResult<String, String>> send(
            String topic,
            String key,
            String message
    ) {

        CompletableFuture<SendResult<String, String>> future =
                kafkaTemplate.send(topic, key, message);

        future.whenComplete((result, ex) -> {

            if (ex != null) {
                log.error(
                        "[KAFKA][FAIL] topic={}, key={}",
                        topic,
                        key,
                        ex
                );
                return;
            }

            RecordMetadata metadata = result.getRecordMetadata();

            log.info(
                    "[KAFKA][SUCCESS] topic={}, partition={}, offset={}, key={}",
                    metadata.topic(),
                    metadata.partition(),
                    metadata.offset(),
                    key
            );
        });

        return future;
    }
}
