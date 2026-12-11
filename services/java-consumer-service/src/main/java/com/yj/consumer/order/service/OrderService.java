package com.yj.consumer.order.service;

import com.yj.consumer.order.dto.OrderCreatePayload;
import com.yj.consumer.order.dto.OrderUpdatePayload;
import com.yj.consumer.order.dto.OrderCancelPayload;
import com.yj.consumer.order.entity.Order;
import com.yj.consumer.order.repository.OrderRepository;

import jakarta.persistence.EntityManager;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.validation.annotation.Validated;

@Slf4j
@Service
@Validated
@Transactional
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final EntityManager entityManager;

    public void create(@NotNull @Valid OrderCreatePayload payload) {

        Order order = Order.create(payload.orderId(), payload.userId(), payload.amount());

        entityManager.persist(order);

        log.info("[ORDER][CREATE] orderId={}", order.getOrderId());
    }

    public void update(@NotNull @Valid OrderUpdatePayload payload) {

        Order order = findOrder(payload.orderId());

        order.update(payload.amount());

        log.info("[ORDER][UPDATE] orderId={}", order.getOrderId());
    }

    public void cancel(@NotNull @Valid OrderCancelPayload payload) {

        Order order = findOrder(payload.orderId());

        order.cancel();

        log.info("[ORDER][CANCEL] orderId={}", order.getOrderId());
    }

    private Order findOrder(Long orderId) {

        return orderRepository.findById(orderId).orElseThrow(() -> new IllegalStateException("Order not found: " + orderId));
    }
}