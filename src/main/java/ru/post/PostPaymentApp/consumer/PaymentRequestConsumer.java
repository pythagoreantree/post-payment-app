package ru.post.PostPaymentApp.consumer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import ru.post.PostPaymentApp.domain.PaymentEvent;
import ru.post.PostPaymentApp.domain.ProcessedEvent;
import ru.post.PostPaymentApp.jpa.ProcessedEventRepository;
import ru.post.PostPaymentApp.service.PaymentProcessorService;

import java.time.LocalDateTime;

@Slf4j
@Component
public class PaymentRequestConsumer {

    public static final String PROCESSING = "PROCESSING";

    @Autowired
    private PaymentProcessorService paymentProcessor;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @KafkaListener(
            topics = "payment-requests",
            groupId = "payment-processor",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void handlePaymentRequest(
            @Payload PaymentEvent event,
            @Header(KafkaHeaders.RECEIVED_KEY) String correlationId,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(KafkaHeaders.RECEIVED_TIMESTAMP) long timestamp,
            Acknowledgment ack) {

        log.info("Received payment request: correlationId={}, event={}, partition={}, offset={}",
                correlationId, event, partition, offset);

        try {

            if (processedEventRepository.existsByEventId(event.getEventId())) {
                log.warn("Duplicate event {}", event.getEventId());
                ack.acknowledge();
                return;
            }

            validateEvent(event);

            var creationTime = LocalDateTime.now();
            processedEventRepository.save(ProcessedEvent.builder()
                    .eventId(event.getEventId())
                    .payload(event.toString())
                    .status(PROCESSING)
                    .createdAt(creationTime)
                    .updatedAt(creationTime)
                    .build()
            );

            paymentProcessor.processPayment(event);
            ack.acknowledge();

            log.info("Successfully processed payment: {}", correlationId);

        } catch (Exception e) {
            log.error("Failed to process payment: correlationId={}, error={}",
                    correlationId, e.getMessage(), e);
            throw new RuntimeException("Payment processing failed", e);
        }
    }

    private void validateEvent(PaymentEvent event) throws IllegalArgumentException {
        if (event == null || event.getEventId() == null) {
            throw new IllegalArgumentException("Invalid payment event");
        }
    }

    private void processPayment(PaymentEvent event) {
        log.info("Processing payment: {}", event.getEventId());
    }
}
