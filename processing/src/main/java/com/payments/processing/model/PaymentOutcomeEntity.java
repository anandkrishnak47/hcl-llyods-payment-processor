package com.payments.processing.model;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "payment_outcomes")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class PaymentOutcomeEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private UUID paymentId;
    private String debitAccountId;
    private String creditAccountId;

    @Column(precision = 19, scale = 4)
    private BigDecimal amount;

    private String currency;
    private String status;         // PROCESSED | HELD | REJECTED
    private Instant processedAt;
    private long processingTimeMs;
}
