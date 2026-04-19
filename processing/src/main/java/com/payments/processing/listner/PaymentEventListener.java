package com.payments.processing.listner;

import com.payments.processing.model.PaymentMetrics;
import com.payments.processing.model.PaymentOutcomeEntity;
import com.payments.processing.model.dto.PaymentEvent;
import com.payments.processing.model.dto.PaymentOutcome;
import com.payments.processing.repository.PaymentOutcomeRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;

@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentEventListener {

    private static final BigDecimal HELD_THRESHOLD =
            new BigDecimal("250000");

    private final PaymentOutcomeRepository outcomeRepo;
    private final KafkaTemplate<String, PaymentOutcome> kafka;
    private final PaymentMetrics metrics;

    @KafkaListener(
            topics = "payments.submitted",
            groupId = "payment-processor-group",
            containerFactory = "paymentKafkaListenerContainerFactory")
    public void consume(PaymentEvent event) {
        long start = System.currentTimeMillis();

        String status = event.getAmount()
                .compareTo(HELD_THRESHOLD) > 0
                ? "HELD" : "PROCESSED";

        long ms = System.currentTimeMillis() - start;

        // 1. Persist FIRST
        var entity = PaymentOutcomeEntity.builder()
                .paymentId(event.getPaymentId())
                .debitAccountId(event.getDebitAccountId())
                .creditAccountId(event.getCreditAccountId())
                .amount(event.getAmount())
                .currency(event.getCurrency())
                .status(status)
                .processedAt(Instant.now())
                .processingTimeMs(ms)
                .build();
        outcomeRepo.save(entity);

        // 2. Update live counters
        metrics.record(status, ms);

        // 3. Publish outcome
        var outcome = new PaymentOutcome(
                event.getPaymentId(), status, Instant.now());
        kafka.send("payments.processed",
                event.getDebitAccountId(), outcome);

        log.info("Processed {} → {}", event.getPaymentId(), status);
    }

    @KafkaListener(
            topics = "payments.dlq",
            groupId = "payment-processor-group-dlq-consumer",
            containerFactory = "dlqKafkaListenerContainerFactory")
    public void consumeDlq(
            ConsumerRecord<String, Object> record) {

        log.error("DLQ message received: topic={} partition={} offset={}",
                record.topic(), record.partition(), record.offset());

        // Extract exception details from headers Spring Kafka added
        byte[] exceptionHeader = record.headers()
                .lastHeader("kafka_dlt-exception-message") != null
                ? record.headers()
                .lastHeader("kafka_dlt-exception-message").value()
                : "unknown".getBytes();

        log.error("Original exception: {}",
                new String(exceptionHeader));

        // Persist to dlq_events table for ops visibility
        // dlqEventRepository.save(...);
    }
}
