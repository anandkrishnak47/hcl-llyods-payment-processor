package com.payments.processing.repository;

import com.payments.processing.model.PaymentOutcomeEntity;
import com.payments.processing.model.dto.StatusSummary;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface PaymentOutcomeRepository
        extends JpaRepository<PaymentOutcomeEntity, Long> {

    // ── /api/reports/activity — single filter ─────────────────────────────

    Page<PaymentOutcomeEntity> findByStatus(
            String status, Pageable pageable);

    // ── /api/reports/activity — accountId filter ──────────────────────────
    // Matches payments where accountId appears on either side
    @Query("""
            SELECT p FROM PaymentOutcomeEntity p
            WHERE p.debitAccountId  = :accountId
               OR p.creditAccountId = :accountId
            """)
    Page<PaymentOutcomeEntity> findByAccountId(
            @Param("accountId") String accountId,
            Pageable pageable);

    // ── /api/reports/activity — accountId + status combined ───────────────
    @Query("""
            SELECT p FROM PaymentOutcomeEntity p
            WHERE (p.debitAccountId  = :accountId
               OR  p.creditAccountId = :accountId)
              AND p.status = :status
            """)
    Page<PaymentOutcomeEntity> findByAccountIdAndStatus(
            @Param("accountId") String accountId,
            @Param("status")    String status,
            Pageable pageable);

    // ── /api/reports/activity — date range filter ─────────────────────────
    @Query("""
            SELECT p FROM PaymentOutcomeEntity p
            WHERE p.processedAt >= :from
              AND p.processedAt <= :to
            ORDER BY p.processedAt DESC
            """)
    Page<PaymentOutcomeEntity> findByDateRange(
            @Param("from") Instant from,
            @Param("to")   Instant to,
            Pageable pageable);

    // ── /api/reports/activity — status + date range combined ──────────────
    @Query("""
            SELECT p FROM PaymentOutcomeEntity p
            WHERE p.status        = :status
              AND p.processedAt  >= :from
              AND p.processedAt  <= :to
            ORDER BY p.processedAt DESC
            """)
    Page<PaymentOutcomeEntity> findByStatusAndDateRange(
            @Param("status") String status,
            @Param("from")   Instant from,
            @Param("to")     Instant to,
            Pageable pageable);

    // ── /api/accounts/{accountId}/history ────────────────────────────────
    // Flat list, most recent first, no pagination
    @Query("""
            SELECT p FROM PaymentOutcomeEntity p
            WHERE p.debitAccountId  = :accountId
               OR p.creditAccountId = :accountId
            ORDER BY p.processedAt DESC
            """)
    List<PaymentOutcomeEntity> findHistoryByAccountId(
            @Param("accountId") String accountId);

    // ── /api/reports/summary — counts ────────────────────────────────────
    long countByStatus(String status);

    // ── /api/reports/summary — amounts ───────────────────────────────────
    @Query("""
            SELECT COALESCE(SUM(p.amount), 0)
            FROM PaymentOutcomeEntity p
            """)
    BigDecimal sumTotalAmount();

    @Query("""
            SELECT COALESCE(SUM(p.amount), 0)
            FROM PaymentOutcomeEntity p
            WHERE p.status = :status
            """)
    BigDecimal sumAmountByStatus(
            @Param("status") String status);

    // ── /api/reports/summary — date range of records ─────────────────────
    @Query("SELECT MIN(p.processedAt) FROM PaymentOutcomeEntity p")
    Optional<Instant> findEarliestProcessedAt();

    @Query("SELECT MAX(p.processedAt) FROM PaymentOutcomeEntity p")
    Optional<Instant> findLatestProcessedAt();

    // ── /api/reports/summary — grouped projection ─────────────────────────
    // Single query replacing three separate countByStatus calls.
    // Returns one StatusSummary row per status value.
    @Query("""
            SELECT new com.payments.processing.model.dto.StatusSummary(
                p.status,
                COUNT(p),
                COALESCE(SUM(p.amount), 0)
            )
            FROM PaymentOutcomeEntity p
            GROUP BY p.status
            """)
    List<StatusSummary> findSummaryGroupedByStatus();

    // ── /api/metrics/summary — average processing time ───────────────────
    @Query("""
            SELECT COALESCE(AVG(p.processingTimeMs), 0)
            FROM PaymentOutcomeEntity p
            """)
    Double findAvgProcessingTimeMs();

    @Query("""
            SELECT COALESCE(AVG(p.processingTimeMs), 0)
            FROM PaymentOutcomeEntity p
            WHERE p.status = :status
            """)
    Double findAvgProcessingTimeMsByStatus(
            @Param("status") String status);

    // ── Existence check — used before persisting to catch duplicates ──────
    boolean existsByPaymentId(UUID paymentId);
}
