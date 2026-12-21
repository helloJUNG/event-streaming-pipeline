package com.yj.consumer.dlq.entity;

import com.yj.consumer.dlq.dto.DlqMessageResponse;
import com.yj.consumer.dlq.type.DlqReplayStatus;
import jakarta.persistence.*;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "dlq_replay_history")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class DlqReplayHistory {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "replay_id")
    private Long replayId;

    @Column(name = "event_id")
    private UUID eventId;

    @Column(name = "dlq_topic", nullable = false)
    private String dlqTopic;

    @Column(name = "dlq_partition", nullable = false)
    private int dlqPartition;

    @Column(name = "dlq_offset", nullable = false)
    private long dlqOffset;

    @Column(name = "target_topic", nullable = false)
    private String targetTopic;

    @Column(name = "target_partition", nullable = false)
    private int targetPartition;

    @Column(name = "target_offset")
    private Long targetOffset;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private DlqReplayStatus status;

    @Column(name = "error_message", columnDefinition = "TEXT")
    private String errorMessage;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "completed_at")
    private Instant completedAt;

    private DlqReplayHistory(UUID eventId, DlqMessageResponse message) {

        this.eventId = eventId;

        this.dlqTopic = message.topic();
        this.dlqPartition = message.partition();
        this.dlqOffset = message.offset();

        this.targetTopic = message.originalTopic();
        this.targetPartition = message.originalPartition();

        this.status = DlqReplayStatus.PENDING;
        this.createdAt = Instant.now();
    }

    public static DlqReplayHistory create(UUID eventId, DlqMessageResponse message) {

        return new DlqReplayHistory(eventId, message);
    }

    public void complete(long targetOffset) {

        validateStatus();

        this.targetOffset = targetOffset;
        this.status = DlqReplayStatus.REPUBLISHED;
        this.completedAt = Instant.now();
    }

    public void fail(String errorMessage) {

        validateStatus();

        this.errorMessage = errorMessage;
        this.status = DlqReplayStatus.FAILED;
        this.completedAt = Instant.now();
    }

    private void validateStatus() {

        if (this.status != DlqReplayStatus.PENDING) {

            throw new IllegalStateException("Replay history is already completed: " + replayId);
        }
    }
}