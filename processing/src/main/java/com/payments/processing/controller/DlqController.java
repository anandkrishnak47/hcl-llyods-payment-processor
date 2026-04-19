package com.payments.processing.controller;

import com.payments.processing.model.DlqEvent;
import com.payments.processing.repository.DlqEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/dlq")
@RequiredArgsConstructor
@Slf4j
public class DlqController {

    private final DlqEventRepository dlqEventRepository;

    // GET /api/dlq/events?page=0&size=20
    @GetMapping("/events")
    public ResponseEntity<Page<DlqEvent>> getDlqEvents(
            Pageable pageable) {
        return ResponseEntity.ok(
                dlqEventRepository
                        .findAllByOrderByFailedAtDesc(pageable));
    }

    // GET /api/dlq/events/count
    @GetMapping("/events/count")
    public ResponseEntity<Map<String, Long>> getDlqCount() {
        return ResponseEntity.ok(Map.of(
                "total", dlqEventRepository.count(),
                "fromSubmitted", dlqEventRepository
                        .countByOriginalTopic("payments.submitted")
        ));
    }
}
