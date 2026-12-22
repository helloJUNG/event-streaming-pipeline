package com.yj.consumer.dlq.repository;

import com.yj.consumer.dlq.entity.DlqReplayHistory;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface DlqReplayHistoryRepository extends JpaRepository<DlqReplayHistory, Long> {

    long countByDlqTopicAndDlqPartitionAndDlqOffset(String dlqTopic, int dlqPartition, long dlqOffset);

    List<DlqReplayHistory> findByDlqTopicAndDlqPartitionAndDlqOffsetOrderByCreatedAtDesc(String dlqTopic, int dlqPartition, long dlqOffset);

    @Query(value = """
            SELECT 1
            FROM pg_advisory_xact_lock(
                hashtextextended(:lockKey, 0)
            )
            """, nativeQuery = true)
    Integer acquireReplayLock(@Param("lockKey") String lockKey);
}