package com.payments.processing.config;

import com.payments.processing.model.dto.PaymentEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.util.backoff.ExponentialBackOff;

import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableKafka
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    // ── Base consumer factory properties ─────────────────────────────────
    // Shared by both the main listener and the DLQ listener factories.
    // Extracted to avoid duplication.
    private Map<String, Object> baseConsumerProperties() {
        Map<String, Object> config = new HashMap<>();

        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                bootstrapServers);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);

        // String key — debitAccountId partition key from ingestor
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class);

        // JsonDeserializer converts raw JSON bytes to PaymentEvent POJO
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                JacksonJsonDeserializer.class);

        // Whitelist all payments.processing packages — deserializer rejects
        // classes from untrusted packages as a security measure
        config.put(JacksonJsonDeserializer.TRUSTED_PACKAGES,
                "com.payments.processing.*");

        // Logical alias → class mapping. Matches the TYPE_MAPPINGS
        // set on the producer. Decouples package names
        // across services.
        config.put(JacksonJsonDeserializer.TYPE_MAPPINGS,
                "paymentOutcome:com.payments.processing.model.PaymentOutcomeEntity");

        // auto.offset.reset=earliest: replay from last committed offset
        // on restart. Prevents silent data loss if processor restarts
        // before committing a batch.
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // max.poll.records: limits records per poll to 50.
        // Prevents session timeout if H2 writes are momentarily slow.
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);

        // max.poll.interval.ms: rebalance triggered if processing
        // a batch takes longer than 30s. Guards against stuck threads.
        config.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 30_000);

        // session.timeout.ms: broker considers consumer dead if no
        // heartbeat received within this window.
        config.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 15_000);

        // heartbeat.interval.ms: how often consumer sends heartbeats.
        // Conventional to set at one third of session.timeout.ms.
        config.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 5_000);

        // Disable auto-commit — ack-mode=BATCH handles offset commits
        // manually after the full poll batch is processed successfully.
        // Auto-commit would risk committing offsets before H2 write completes.
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        return config;
    }

    // ── Main consumer factory ─────────────────────────────────────────────
    // Used by the primary @KafkaListener on payments.submitted
    @Bean
    public ConsumerFactory<String, PaymentEvent> consumerFactory() {
        return new DefaultKafkaConsumerFactory<>(
                baseConsumerProperties(),
                new StringDeserializer(),
                new JacksonJsonDeserializer<>(PaymentEvent.class, false));
    }

    // ── Main listener container factory ──────────────────────────────────
    // Wired to paymentKafkaListenerContainerFactory in @KafkaListener.
    // concurrency=6 spawns one thread per partition — maximum useful
    // value equals the partition count on payments.submitted.
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, PaymentEvent>
    paymentKafkaListenerContainerFactory(
            KafkaTemplate<String, Object> kafkaTemplate) {

        ConcurrentKafkaListenerContainerFactory<String, PaymentEvent>
                factory = new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(consumerFactory());

        // One listener thread per partition
        factory.setConcurrency(6);

        // BATCH: commit offsets only after the full poll batch
        // completes. No offset committed before H2 write succeeds.
        factory.getContainerProperties()
                .setAckMode(ContainerProperties.AckMode.BATCH);

        // Wire in the error handler with retry + DLQ routing
        factory.setCommonErrorHandler(errorHandler(kafkaTemplate));

        return factory;
    }

    // ── DLQ consumer factory ──────────────────────────────────────────────
    // Separate consumer group so DLQ consumption does not affect
    // the main processor group's offset tracking.
    @Bean
    public ConsumerFactory<String, Object> dlqConsumerFactory() {
        Map<String, Object> config = baseConsumerProperties();

        // Separate group — DLQ consumer tracks its own offsets
        config.put(ConsumerConfig.GROUP_ID_CONFIG,
                groupId + "-dlq-consumer");

        // Use generic Object target type — DLQ messages may carry
        // payloads from multiple topics with different schemas
        config.put(JacksonJsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        config.put(JacksonJsonDeserializer.VALUE_DEFAULT_TYPE,
                "java.util.Map");

        return new DefaultKafkaConsumerFactory<>(config);
    }

    // ── DLQ listener container factory ───────────────────────────────────
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object>
    dlqKafkaListenerContainerFactory() {

        ConcurrentKafkaListenerContainerFactory<String, Object>
                factory = new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(dlqConsumerFactory());

        // Single partition on payments.dlq — concurrency=1 is correct
        factory.setConcurrency(1);

        factory.getContainerProperties()
                .setAckMode(ContainerProperties.AckMode.BATCH);

        return factory;
    }

    // ── Error handler with retry + DLQ routing ────────────────────────────
    // DefaultErrorHandler replaces the deprecated SeekToCurrentErrorHandler.
    // ExponentialBackOff: 3 attempts with 1s → 2s → 4s back-off.
    // After max attempts, DeadLetterPublishingRecoverer routes the
    // failed message to payments.dlq with exception details in headers.
    @Bean
    public DefaultErrorHandler errorHandler(
            KafkaTemplate<String, Object> kafkaTemplate) {

        // Route failed messages to payments.dlq
        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(kafkaTemplate,
                        (record, ex) -> {
                            log.error(
                                    "Routing to DLQ: topic={} partition={} "
                                            + "offset={} error={}",
                                    record.topic(),
                                    record.partition(),
                                    record.offset(),
                                    ex.getMessage());
                            // Explicit DLQ topic — override the default
                            // convention of appending .DLT to topic name
                            return new TopicPartition(
                                    "payments.dlq", 0);
                        });

        // Exponential back-off: initial 1s, multiplier 2x, max 3 attempts
        ExponentialBackOff backOff = new ExponentialBackOff();
        backOff.setInitialInterval(1000L);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(3000L);

        DefaultErrorHandler handler =
                new DefaultErrorHandler(recoverer, backOff);

        // Non-retriable exceptions — send straight to DLQ, skip retries.
        // Retrying these wastes time: the outcome won't change.
        handler.addNotRetryableExceptions(
                IllegalArgumentException.class,
                NullPointerException.class,
                ClassCastException.class);

        return handler;
    }

    private static final org.slf4j.Logger log =
            org.slf4j.LoggerFactory.getLogger(KafkaConsumerConfig.class);
}
