package com.yj.consumer.event.entity;

import com.yj.consumer.event.dto.EventMessage;
import com.yj.consumer.event.type.EventType;

import jakarta.persistence.*;

import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Entity
@Table(name = "processed_events")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class ProcessedEvent {

    @Id
    @Column(name = "event_id")
    private UUID eventId;

    @Enumerated(EnumType.STRING)
    @Column(name = "event_type", nullable = false, length = 100)
    private EventType eventType;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(nullable = false, columnDefinition = "jsonb")
    private Map<String, Object> payload;

    @Column(name = "event_ts", nullable = false)
    private Instant eventTs;

    @Column(name = "processed_at", nullable = false)
    private Instant processedAt;

    private ProcessedEvent(EventMessage event) {
        this.eventId = event.id();
        this.eventType = event.type();
        this.payload = event.payload();
        this.eventTs = event.ts();
        this.processedAt = Instant.now();
    }

    public static ProcessedEvent from(EventMessage event) {
        return new ProcessedEvent(event);
    }
}