package com.payments.processing.config;


import com.payments.processing.model.DlqEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;


import java.time.Instant;

@Configuration
@RequiredArgsConstructor
@Slf4j
public class ErrorHandlerConfig {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final com.payments.processing.repository.DlqEventRepository dlqEventRepository;

    private static final String DLQ_TOPIC = "payments.dlq";

    @Bean
    public DefaultErrorHandler defaultErrorHandler() {

        // ── Dead Letter Recoverer ─────────────────────────────────────────
        // Called after all retry attempts are exhausted.
        // Routes the failed record to payments.dlq with the original
        // exception details preserved in Kafka message headers.
        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(
                        kafkaTemplate,
                        (record, ex) -> {

                            log.error(
                                    "[DLQ] Exhausted retries. Routing to {}. "
                                            + "topic={} partition={} offset={} "
                                            + "key={} error={}",
                                    DLQ_TOPIC,
                                    record.topic(),
                                    record.partition(),
                                    record.offset(),
                                    record.key(),
                                    ex.getMessage());

                            // Persist to dlq_events table so ops can
                            // query failed messages without reading Kafka
                            persistDlqEvent(record, ex);

                            // Override default DLT naming convention.
                            // Spring default would route to
                            // "payments.submitted.DLT" — we want a single
                            // centralised DLQ topic instead.
                            return new TopicPartition(DLQ_TOPIC, 0);
                        });

        // Headers added automatically by DeadLetterPublishingRecoverer:
        // kafka_dlt-original-topic      → where the message came from
        // kafka_dlt-original-partition  → original partition number
        // kafka_dlt-original-offset     → original offset
        // kafka_dlt-exception-fqcn      → fully qualified exception class
        // kafka_dlt-exception-message   → exception message string
        // kafka_dlt-exception-stacktrace→ full stack trace

        // ── Exponential back-off ──────────────────────────────────────────
        // Attempt 1: immediate
        // Attempt 2: wait 1000ms
        // Attempt 3: wait 2000ms
        // Attempt 4: wait 4000ms → exhausted → DLQ
        // Total max wait before DLQ: ~7 seconds per failed message
        ExponentialBackOff backOff =
                new ExponentialBackOff();

        // maxAttempts includes the first attempt.
        // 4 = 1 original + 3 retries.
        backOff.setMaxAttempts(4);

        // Cap back-off at 5 seconds to avoid holding up the partition
        // for too long during a burst of failures
        backOff.setMaxInterval(5_000L);

        // ── Build the handler ─────────────────────────────────────────────
        DefaultErrorHandler handler =
                new DefaultErrorHandler(recoverer, backOff);

        // ── Non-retriable exceptions ──────────────────────────────────────
        // These go straight to DLQ — retrying them will never succeed.
        // Deserialization errors, null pointer, bad cast, invalid argument
        // are all deterministic failures.
        handler.addNotRetryableExceptions(
                IllegalArgumentException.class,
                NullPointerException.class,
                ClassCastException.class,
                NumberFormatException.class);

        // ── Retriable exceptions ──────────────────────────────────────────
        // By default all exceptions are retriable except those listed above.
        // The following are the ones we specifically expect to be transient:
        // DataAccessException    → H2 write momentarily unavailable
        // KafkaException         → broker glitch on outcome publish
        // You do not need to list these explicitly — they retry by default.
        // Listed here as documentation only.

        // ── Logging ───────────────────────────────────────────────────────
        // Log each retry attempt so you can see the back-off in action
        // during the smoke test
        handler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn("[RETRY] attempt={} topic={} partition={} "
                                + "offset={} error={}",
                        deliveryAttempt,
                        record.topic(),
                        record.partition(),
                        record.offset(),
                        ex.getMessage()));

        return handler;
    }

    // ── DLQ event persistence ─────────────────────────────────────────────
    // Saves a row to dlq_events so ops can query failed messages
    // via GET /api/dlq/events without needing to read the Kafka topic
    private void persistDlqEvent(
            ConsumerRecord<?, ?> record, Exception ex) {
        try {
            String rawPayload = record.value() != null
                    ? record.value().toString()
                    : "null";

            DlqEvent event = DlqEvent.builder()
                    .originalTopic(record.topic())
                    .originalPartition(record.partition())
                    .originalOffset(record.offset())
                    .messageKey(record.key() != null
                            ? record.key().toString() : null)
                    .errorMessage(ex.getMessage())
                    .exceptionClass(ex.getClass().getName())
                    .rawPayload(rawPayload)
                    .failedAt(Instant.now())
                    .build();

            dlqEventRepository.save(event);

        } catch (Exception persistEx) {
            // Never let DLQ persistence failure block the recoverer —
            // the message must still route to the Kafka DLQ topic
            // even if the DB write fails
            log.error("Failed to persist DLQ event to DB: {}",
                    persistEx.getMessage());
        }
    }
}
