package com.yj.consumer.dlq.service;

import com.yj.consumer.dlq.dto.DlqMessageResponse;
import com.yj.consumer.dlq.dto.DlqReplayHistoryResponse;
import com.yj.consumer.dlq.entity.DlqReplayHistory;
import com.yj.consumer.dlq.repository.DlqReplayHistoryRepository;
import com.yj.consumer.kafka.topic.KafkaTopics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.UUID;

@Slf4j
@Service
@Transactional
@RequiredArgsConstructor
public class DlqReplayHistoryService {

    private final DlqReplayHistoryRepository historyRepository;

    private static final long MAX_REPLAY_COUNT = 5L;

    public Long create(UUID eventId, DlqMessageResponse message) {

        acquireReplayLock(message);

        validateReplayCount(message);

        DlqReplayHistory history = DlqReplayHistory.create(eventId, message);

        historyRepository.save(history);

        log.info("[DLQ][HISTORY][CREATE] replayId={}, eventId={}", history.getReplayId(), eventId);

        return history.getReplayId();
    }

    public void complete(Long replayId, long targetOffset) {

        DlqReplayHistory history = findHistory(replayId);

        history.complete(targetOffset);

        log.info("[DLQ][HISTORY][COMPLETE] replayId={}, targetOffset={}", replayId, targetOffset);
    }

    public void fail(Long replayId, String errorMessage) {

        DlqReplayHistory history = findHistory(replayId);

        history.fail(errorMessage);

        log.warn("[DLQ][HISTORY][FAIL] replayId={}, message={}", replayId, errorMessage);
    }

    @Transactional(readOnly = true)
    public List<DlqReplayHistoryResponse> findHistory(int partition, long offset) {

        List<DlqReplayHistory> histories = historyRepository.findByDlqTopicAndDlqPartitionAndDlqOffsetOrderByCreatedAtDesc(KafkaTopics.APP_EVENTS_DLQ, partition, offset);

        return histories.stream().map(DlqReplayHistoryResponse::from).toList();
    }


    private DlqReplayHistory findHistory(Long replayId) {

        return historyRepository.findById(replayId).orElseThrow(() -> new IllegalStateException("Replay history not found: " + replayId));
    }

    private void validateReplayCount(DlqMessageResponse message) {

        long replayCount = historyRepository.countByDlqTopicAndDlqPartitionAndDlqOffset(message.topic(), message.partition(), message.offset());

        if (replayCount >= MAX_REPLAY_COUNT) {

            throw new ResponseStatusException(HttpStatus.CONFLICT, "Maximum replay count exceeded");
        }
    }

    private void acquireReplayLock(DlqMessageResponse message) {

        String lockKey = String.format("dlq:replay:%s:%d:%d", message.topic(), message.partition(), message.offset());

        historyRepository.acquireReplayLock(lockKey);
    }
}