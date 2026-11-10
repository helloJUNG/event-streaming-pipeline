package com.yj.api_service.event.controller;

import com.yj.api_service.event.dto.EventRequest;
import com.yj.api_service.event.service.EventService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

@RestController
@RequiredArgsConstructor
@RequestMapping("/events")
public class EventController {

    private final EventService eventService;

    @PostMapping
    public CompletableFuture<ResponseEntity<Map<String, String>>> publish(
            @RequestBody EventRequest request) {

        return eventService.publish(request)
                .thenApply(eventId ->
                        ResponseEntity.accepted().body(
                                Map.of(
                                        "eventId", eventId,
                                        "status", "PUBLISHED"
                                )
                        )
                );
    }
}
