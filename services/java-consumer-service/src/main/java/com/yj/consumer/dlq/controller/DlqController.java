package com.yj.consumer.dlq.controller;

import com.yj.consumer.dlq.dto.DlqMessageResponse;
import com.yj.consumer.dlq.dto.DlqReplayHistoryResponse;
import com.yj.consumer.dlq.dto.DlqReplayResponse;
import com.yj.consumer.dlq.service.DlqService;
import jakarta.validation.constraints.PositiveOrZero;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/dlq/messages")
@RequiredArgsConstructor
public class DlqController {

    private final DlqService dlqService;

    @GetMapping("/{partition}/{offset}")
    public DlqMessageResponse findMessage(@PathVariable @PositiveOrZero int partition, @PathVariable @PositiveOrZero long offset) {

        return dlqService.findMessage(partition, offset);
    }

    @PostMapping("/{partition}/{offset}/replay")
    public CompletableFuture<DlqReplayResponse> replay(@PathVariable @PositiveOrZero int partition, @PathVariable @PositiveOrZero long offset) {

        return dlqService.replay(partition, offset);
    }

    @GetMapping("/{partition}/{offset}/history")
    public List<DlqReplayHistoryResponse> findHistory(@PathVariable @PositiveOrZero int partition, @PathVariable @PositiveOrZero long offset) {

        return dlqService.findHistory(partition, offset);
    }
}