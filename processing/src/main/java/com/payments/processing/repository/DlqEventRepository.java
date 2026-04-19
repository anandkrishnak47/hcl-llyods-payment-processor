package com.payments.processing.repository;

import com.payments.processing.model.DlqEvent;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface DlqEventRepository
        extends JpaRepository<DlqEvent, Long> {

    List<DlqEvent> findByOriginalTopicOrderByFailedAtDesc(
            String originalTopic);

    List<DlqEvent> findByExceptionClassOrderByFailedAtDesc(
            String exceptionClass);

    Page<DlqEvent> findAllByOrderByFailedAtDesc(Pageable pageable);

    long countByOriginalTopic(String originalTopic);
}
