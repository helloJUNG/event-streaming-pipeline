package com.yj.consumer.kafka.config;

import com.yj.consumer.kafka.topic.KafkaTopics;
import jakarta.validation.ConstraintViolationException;

import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConsumerConfig {

    private static final long RETRY_INTERVAL = 1000L;
    private static final long MAX_RETRY_ATTEMPTS = 3L;

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> kafkaTemplate) {

        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(kafkaTemplate,
                        (record, exception) -> new TopicPartition(KafkaTopics.APP_EVENTS_DLQ, record.partition()));

        recoverer.setFailIfSendResultIsError(true);

        FixedBackOff backOff = new FixedBackOff(RETRY_INTERVAL, MAX_RETRY_ATTEMPTS);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);

        errorHandler.addNotRetryableExceptions(ConstraintViolationException.class, DataIntegrityViolationException.class, IllegalArgumentException.class, IllegalStateException.class);

        errorHandler.setCommitRecovered(true);

        return errorHandler;
    }
}