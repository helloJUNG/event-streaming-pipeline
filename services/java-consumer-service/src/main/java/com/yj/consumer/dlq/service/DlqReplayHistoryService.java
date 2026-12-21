package com.yj.consumer.dlq.service;

import com.yj.consumer.dlq.dto.DlqMessageResponse;
import com.yj.consumer.dlq.entity.DlqReplayHistory;
import com.yj.consumer.dlq.repository.DlqReplayHistoryRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Slf4j
@Service
@Transactional
@RequiredArgsConstructor
public class DlqReplayHistoryService {

    private final DlqReplayHistoryRepository historyRepository;

    public Long create(UUID eventId, DlqMessageResponse message) {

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

    private DlqReplayHistory findHistory(Long replayId) {

        return historyRepository.findById(replayId).orElseThrow(() -> new IllegalStateException("Replay history not found: " + replayId));
    }
}