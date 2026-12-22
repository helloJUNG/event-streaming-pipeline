package com.yj.consumer.dlq.dto;

import com.yj.consumer.dlq.entity.DlqReplayHistory;
import com.yj.consumer.dlq.type.DlqReplayStatus;

import java.time.Instant;
import java.util.UUID;

public record DlqReplayHistoryResponse(
        Long replayId,
        UUID eventId,
        String dlqTopic,
        int dlqPartition,
        long dlqOffset,
        String targetTopic,
        int targetPartition,
        Long targetOffset,
        DlqReplayStatus status,
        String errorMessage,
        Instant createdAt,
        Instant completedAt
) {

    public static DlqReplayHistoryResponse from(DlqReplayHistory history) {

        return new DlqReplayHistoryResponse(
                history.getReplayId(),
                history.getEventId(),
                history.getDlqTopic(),
                history.getDlqPartition(),
                history.getDlqOffset(),
                history.getTargetTopic(),
                history.getTargetPartition(),
                history.getTargetOffset(),
                history.getStatus(),
                history.getErrorMessage(),
                history.getCreatedAt(),
                history.getCompletedAt()
        );
    }
}