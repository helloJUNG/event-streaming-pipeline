package com.yj.consumer.event.service;

import com.yj.consumer.event.dto.EventMessage;
import com.yj.consumer.event.repository.ProcessedEventRepository;
import com.yj.consumer.order.dto.OrderCreatePayload;
import com.yj.consumer.order.dto.OrderUpdatePayload;
import com.yj.consumer.order.dto.OrderCancelPayload;
import com.yj.consumer.order.service.OrderService;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.validation.annotation.Validated;

import tools.jackson.databind.ObjectMapper;

@Slf4j
@Service
@Validated
@Transactional
@RequiredArgsConstructor
public class EventService {

    private final ObjectMapper objectMapper;
    private final OrderService orderService;
    private final ProcessedEventRepository processedEventRepository;

    public boolean process(@NotNull @Valid EventMessage event) {

        int inserted = processedEventRepository.insertIfAbsent(event.id(), event.type().name(), objectMapper.writeValueAsString(event.payload()), event.ts());

        if (inserted == 0) {
            log.info("[EVENT][DUPLICATE] eventId={}", event.id());
            return false;
        }

        switch (event.type()) {
            case ORDER_CREATED -> orderService.create(convertPayload(event, OrderCreatePayload.class));

            case ORDER_UPDATED -> orderService.update(convertPayload(event, OrderUpdatePayload.class));

            case ORDER_CANCELLED -> orderService.cancel(convertPayload(event, OrderCancelPayload.class));
        }

        return true;
    }

    private <T> T convertPayload(EventMessage event, Class<T> targetType) {
        return objectMapper.convertValue(event.payload(), targetType);
    }
}