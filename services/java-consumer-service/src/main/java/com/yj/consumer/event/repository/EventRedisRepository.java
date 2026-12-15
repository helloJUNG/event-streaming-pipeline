package com.yj.consumer.event.repository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Repository;

import java.time.Duration;
import java.util.UUID;

@Slf4j
@Repository
@RequiredArgsConstructor
public class EventRedisRepository {

    private static final String KEY_PREFIX = "event:processed:";
    private static final String DONE = "DONE";
    private static final Duration TTL = Duration.ofHours(24);

    private final StringRedisTemplate redisTemplate;

    //Redis Key 존재 여부 확인
    public boolean isProcessed(UUID eventId) {

        try {
            return Boolean.TRUE.equals(redisTemplate.hasKey(createKey(eventId)));
        } catch (DataAccessException e) {
            log.warn("[REDIS][CHECK_FAIL] eventId={}, message={}", eventId, e.getMessage());

            return false;
        }
    }

    //처리가 완료된 이벤트의 UUID를 Redis에 등록
    public void markProcessed(UUID eventId) {

        try {
            redisTemplate.opsForValue().set(createKey(eventId), DONE, TTL);
        } catch (DataAccessException e) {
            log.warn("[REDIS][SAVE_FAIL] eventId={}, message={}", eventId, e.getMessage());
        }
    }

    private String createKey(UUID eventId) {
        return KEY_PREFIX + eventId;
    }
}