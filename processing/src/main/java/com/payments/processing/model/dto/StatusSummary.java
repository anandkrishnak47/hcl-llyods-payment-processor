package com.payments.processing.model.dto;


import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class StatusSummary {

    private String status;
    private Long count;
    private BigDecimal totalAmount;
}
