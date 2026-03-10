package ru.post.PostPaymentApp.domain;

import lombok.Builder;
import lombok.Data;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
@Builder
@Document(collection = "payments")
public class Payment {
    @Id
    private String id;
    private String eventId;
    private String correlationId;
    private String userId;
    private BigDecimal amount;
    private String status;
    private LocalDateTime processedAt;
    private Integer processingTimeSeconds;
}
