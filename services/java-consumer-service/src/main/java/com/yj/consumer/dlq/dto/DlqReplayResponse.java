package com.yj.consumer.dlq.dto;

public record DlqReplayResponse(

        String dlqTopic,
        int dlqPartition,
        long dlqOffset,

        String targetTopic,
        int targetPartition,
        long targetOffset,

        String key,
        String status

) {
}