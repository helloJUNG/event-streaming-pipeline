package com.yj.consumer.order.dto;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;

public record OrderCancelPayload(

        @NotNull
        @Positive
        Long orderId

) {
}
