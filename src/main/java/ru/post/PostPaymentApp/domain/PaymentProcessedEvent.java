package ru.post.PostPaymentApp.domain;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PaymentProcessedEvent {
    private String originalEventId;
    private String correlationId;
    private String userId;
    private BigDecimal amount;
    private String status; // SUCCESS, FAILED, INTERRUPTED
    private Integer processingTimeSeconds;
    private LocalDateTime processedAt;
    private String errorMessage;
}
