package com.yj.consumer.event.dto;

import com.yj.consumer.event.type.EventType;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record EventMessage(

        @NotNull
        UUID id,
        @NotNull
        Instant ts,
        @NotNull
        EventType type,
        @NotNull
        Map<String, Object> payload
) {
}
