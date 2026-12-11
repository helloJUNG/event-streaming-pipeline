package com.yj.consumer.order.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;

public record OrderUpdatePayload(

        @NotNull
        @Positive
        Long orderId,

        @NotNull
        @Positive
        BigDecimal amount
) {
}
