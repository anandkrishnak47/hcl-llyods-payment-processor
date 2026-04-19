package com.payments.processing.controller;

import com.payments.processing.model.Account;
import com.payments.processing.model.PaymentMetrics;
import com.payments.processing.model.PaymentOutcomeEntity;
import com.payments.processing.model.dto.PaymentHistoryResponse;
import com.payments.processing.model.dto.StatusSummary;
import com.payments.processing.repository.AccountRepository;
import com.payments.processing.repository.PaymentOutcomeRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api")
@Slf4j
public class ReportingController {

    private final PaymentOutcomeRepository outcomeRepo;
    private final AccountRepository accountRepo;
    private final PaymentMetrics metrics;

    // ── GET /api/metrics/summary ──────────────────────────────────────────
    // Live in-memory counters — updated in real time by the consumer.
    // Does NOT hit H2 — always instant response.
    @GetMapping("/metrics/summary")
    public ResponseEntity<Map<String, Object>> liveSummary() {
        return ResponseEntity.ok(metrics.summary());
    }

    // ── GET /api/reports/summary ──────────────────────────────────────────
    // Aggregate query from payment_outcomes.
    @GetMapping("/reports/summary")
    public ResponseEntity<Map<String, Object>> reportSummary() {

        List<StatusSummary> breakdown =
                outcomeRepo.findSummaryGroupedByStatus();

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("breakdown", breakdown);
        response.put("totalAmount", outcomeRepo.sumTotalAmount());
        response.put("avgProcessingTimeMs",
                outcomeRepo.findAvgProcessingTimeMs());
        response.put("earliest",
                outcomeRepo.findEarliestProcessedAt().orElse(null));
        response.put("latest",
                outcomeRepo.findLatestProcessedAt().orElse(null));

        return ResponseEntity.ok(response);
    }

    // ── GET /api/reports/activity ─────────────────────────────────────────
    // Paginated. Supports ?status=, ?accountId=, ?from=, ?to= filters.
    // Example: GET /api/reports/activity?status=HELD&page=0&size=10
    @GetMapping("/reports/activity")
    public ResponseEntity<Page<PaymentOutcomeEntity>> activity(
            @RequestParam(required = false) String status,
            @RequestParam(required = false) String accountId,
            @RequestParam(required = false)
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME)
            Instant from,
            @RequestParam(required = false)
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME)
            Instant to,
            Pageable pageable) {

        Page<PaymentOutcomeEntity> result;

        if (accountId != null && status != null) {
            result = outcomeRepo.findByAccountIdAndStatus(
                    accountId, status, pageable);
        } else if (accountId != null) {
            result = outcomeRepo.findByAccountId(accountId, pageable);
        } else if (status != null && from != null && to != null) {
            result = outcomeRepo.findByStatusAndDateRange(
                    status, from, to, pageable);
        } else if (from != null && to != null) {
            result = outcomeRepo.findByDateRange(from, to, pageable);
        } else if (status != null) {
            result = outcomeRepo.findByStatus(status, pageable);
        } else {
            result = outcomeRepo.findAll(pageable);
        }

        return ResponseEntity.ok(result);
    }

    // ── GET /api/accounts/{accountId}/history ─────────────────────────────
    // All outcomes where this account appears on debit or credit side.
    // Most recent first. Enriched with accountName.
    @GetMapping("/accounts/{accountId}/history")
    public ResponseEntity<List<PaymentHistoryResponse>> history(
            @PathVariable String accountId) {

        List<PaymentOutcomeEntity> outcomes =
                outcomeRepo.findHistoryByAccountId(accountId);

        // Enrich with accountName — look up once, reuse for all rows
        String accountName = accountRepo.findById(accountId)
                .map(Account::getAccountName)
                .orElse("Unknown");

        List<PaymentHistoryResponse> response = outcomes.stream()
                .map(o -> PaymentHistoryResponse.builder()
                        .paymentId(o.getPaymentId())
                        .accountId(accountId)
                        .accountName(accountName)
                        .debitAccountId(o.getDebitAccountId())
                        .creditAccountId(o.getCreditAccountId())
                        .amount(o.getAmount())
                        .currency(o.getCurrency())
                        .status(o.getStatus())
                        .processedAt(o.getProcessedAt())
                        .processingTimeMs(o.getProcessingTimeMs())
                        .build())
                .toList();

        return ResponseEntity.ok(response);
    }
}
