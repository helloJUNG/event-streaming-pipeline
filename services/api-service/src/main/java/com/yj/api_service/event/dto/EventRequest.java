package com.yj.api_service.event.dto;

import com.fasterxml.jackson.databind.JsonNode;

public record EventRequest(
        String type,
        JsonNode payload
) {
}
