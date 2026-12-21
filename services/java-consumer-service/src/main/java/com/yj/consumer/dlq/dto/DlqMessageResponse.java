package com.yj.consumer.dlq.dto;

import java.time.Instant;

public record DlqMessageResponse(

        String topic,
        int partition,
        long offset,

        String key,
        String value,
        Instant timestamp,

        String originalTopic,
        Integer originalPartition,
        Long originalOffset,
        String originalConsumerGroup,

        String exceptionClass,
        String exceptionCauseClass,
        String exceptionMessage

) {
}