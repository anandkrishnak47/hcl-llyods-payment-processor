package com.payments.processing.model;

import jakarta.persistence.*;
import lombok.*;
import java.time.Instant;

@Entity
@Table(name = "dlq_events")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class DlqEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private String originalTopic;
    private int originalPartition;
    private long originalOffset;
    private String messageKey;

    @Column(length = 1000)
    private String errorMessage;

    private String exceptionClass;

    @Column(columnDefinition = "TEXT")
    private String rawPayload;

    private Instant failedAt;
}
