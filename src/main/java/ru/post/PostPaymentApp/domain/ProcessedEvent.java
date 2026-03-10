package ru.post.PostPaymentApp.domain;

import lombok.Builder;
import lombok.Data;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.LocalDateTime;

@Data
@Builder
@Document(collection = "processed_events")
public class ProcessedEvent {
    @Id
    private String eventId;
    private String payload; // можно хранить JSON
    private String status; // PROCESSING, COMPLETED, FAILED
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
}
