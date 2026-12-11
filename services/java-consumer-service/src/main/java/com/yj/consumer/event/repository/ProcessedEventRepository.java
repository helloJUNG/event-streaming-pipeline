package com.yj.consumer.event.repository;

import com.yj.consumer.event.entity.ProcessedEvent;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.UUID;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, UUID> {

    @Modifying
    @Query(value = """
            INSERT INTO processed_events (
                event_id,
                event_type,
                payload,
                event_ts
            )
            VALUES (
                :eventId,
                :eventType,
                CAST(:payload AS jsonb),
                :eventTs
            )
            ON CONFLICT (event_id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(@Param("eventId") UUID eventId, @Param("eventType") String eventType, @Param("payload") String payload, @Param("eventTs") Instant eventTs);
}