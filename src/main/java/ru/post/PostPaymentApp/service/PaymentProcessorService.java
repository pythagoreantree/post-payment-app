package ru.post.PostPaymentApp.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;
import ru.post.PostPaymentApp.domain.Payment;
import ru.post.PostPaymentApp.domain.PaymentEvent;
import ru.post.PostPaymentApp.domain.PaymentProcessedEvent;
import ru.post.PostPaymentApp.jpa.PaymentRepository;
import ru.post.PostPaymentApp.jpa.ProcessedEventRepository;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
public class PaymentProcessorService {

    private static final Random RANDOM = new Random();
    private static final int MIN_SECONDS = 30;
    private static final int MAX_SECONDS = 300;

    public static final String INTERRUPTED = "INTERRUPTED";
    public static final String COMPLETED = "COMPLETED";
    public static final String SUCCESS = "SUCCESS";
    public static final String FAILED = "FAILED";

    @Autowired
    private PaymentRepository paymentRepository;

    @Autowired
    private KafkaTemplate<String, PaymentProcessedEvent> kafkaTemplate;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Async("paymentExecutor")
    public CompletableFuture<Void> processPayment(PaymentEvent event) {

        int processingSeconds = MIN_SECONDS + RANDOM.nextInt(MAX_SECONDS - MIN_SECONDS + 1);

        log.info("Starting payment processing for {}, will take {} seconds",
                event.getEventId(), processingSeconds);

        try {
            Thread.sleep(Duration.ofSeconds(processingSeconds).toMillis());

            Payment payment = Payment.builder()
                    .id(UUID.randomUUID().toString())
                    .eventId(event.getEventId())
                    .correlationId(event.getCorrelationId())
                    .userId(event.getUserId().toString())
                    .amount(event.getAmount())
                    .status(SUCCESS)
                    .processedAt(LocalDateTime.now())
                    .processingTimeSeconds(processingSeconds)
                    .build();

            paymentRepository.save(payment);

            processedEventRepository.updateStatus(event.getEventId(), COMPLETED, LocalDateTime.now());

            PaymentProcessedEvent resultEvent = PaymentProcessedEvent.builder()
                    .originalEventId(event.getEventId())
                    .correlationId(event.getCorrelationId())
                    .userId(event.getUserId().toString())
                    .amount(event.getAmount())
                    .status(SUCCESS)
                    .processingTimeSeconds(processingSeconds)
                    .processedAt(LocalDateTime.now())
                    .build();

            kafkaTemplate.send("payment-processed", event.getCorrelationId(), resultEvent)
                    .whenComplete((res, ex) -> {
                        if (ex == null) {
                            log.info("Payment result sent for {}", event.getEventId());
                        } else {
                            log.error("Failed to send payment result", ex);
                        }
                    });

            log.info("Payment {} completed successfully in {}s",
                    event.getEventId(), processingSeconds);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("Payment processing interrupted for {}", event.getEventId());

            sendFailureEvent(event, INTERRUPTED);
            processedEventRepository.updateStatus(event.getEventId(), FAILED, LocalDateTime.now());
        } catch (Exception e) {
            log.error("Payment failed for {}", event.getEventId(), e);

            sendFailureEvent(event, FAILED);
            processedEventRepository.updateStatus(event.getEventId(), FAILED, LocalDateTime.now());
        }
        return CompletableFuture.completedFuture(null);
    }

    private void sendFailureEvent(PaymentEvent event, String status) {
        PaymentProcessedEvent failureEvent = PaymentProcessedEvent.builder()
                .originalEventId(event.getEventId())
                .correlationId(event.getCorrelationId())
                .userId(event.getUserId().toString())
                .amount(event.getAmount())
                .status(status)
                .processedAt(LocalDateTime.now())
                .build();

        kafkaTemplate.send("payment-processed", event.getCorrelationId(), failureEvent);
    }
}
