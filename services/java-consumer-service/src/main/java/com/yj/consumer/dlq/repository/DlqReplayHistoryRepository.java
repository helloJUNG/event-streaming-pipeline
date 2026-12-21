package com.yj.consumer.dlq.repository;

import com.yj.consumer.dlq.entity.DlqReplayHistory;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface DlqReplayHistoryRepository extends JpaRepository<DlqReplayHistory, Long> {

    long countByDlqTopicAndDlqPartitionAndDlqOffset(String dlqTopic, int dlqPartition, long dlqOffset);

    List<DlqReplayHistory> findByDlqTopicAndDlqPartitionAndDlqOffsetOrderByCreatedAtDesc(String dlqTopic, int dlqPartition, long dlqOffset);
}