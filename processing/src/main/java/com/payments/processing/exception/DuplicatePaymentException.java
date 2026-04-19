package com.payments.processing.exception;

import java.util.UUID;

public class DuplicatePaymentException extends RuntimeException {

    private final UUID paymentId;

    public DuplicatePaymentException(UUID paymentId) {
        super("Duplicate paymentId: " + paymentId);
        this.paymentId = paymentId;
    }

    public UUID getPaymentId() {
        return paymentId;
    }
}
