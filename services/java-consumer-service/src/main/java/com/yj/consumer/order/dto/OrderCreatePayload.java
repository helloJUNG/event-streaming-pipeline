package com.yj.consumer.order.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;

public record OrderCreatePayload(

        @NotNull
        @Positive
        Long orderId,

        @NotBlank
        String userId,

        @NotNull
        @Positive
        BigDecimal amount
) {
}
