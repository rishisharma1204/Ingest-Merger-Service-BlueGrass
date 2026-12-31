package com.bluegrass.ingest;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.core.io.ClassPathResource;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

@RestController
public class ApiController {
    private final Store store;
    private final ObjectMapper mapper = new ObjectMapper();

    public ApiController(Store store) {
        this.store = store;
    }

    private String tenant(String header) {
        if (header == null || header.isBlank()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Missing X-Tenant-Id header");
        }
        return header.trim();
    }

    @GetMapping("/healthz")
    public Map<String, String> healthz() {
        return Map.of("status", "ok");
    }

    @GetMapping("/readyz")
    public ResponseEntity> readyz() {
        try {
            store.isReady();
            return ResponseEntity.ok(Map.of("status", "ready"));
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(Map.of("status", "not_ready"));
        }
    }

    @PostMapping("/v1/ingest/members")
    public Map<String, Object> ingestMembers(
            @RequestHeader(value = "X-Tenant-Id", required = false) String tenantId,
            @RequestBody Map<String, Object> payload
    ) {
        String t = tenant(tenantId);
        String snapshotDate = Objects.toString(payload.get("snapshot_date"), "2026-12-23");
        List> data = extractMapList(payload.get("data"));
        return store.ingestMembers(t, snapshotDate, data);
    }

    @PostMapping("/v1/ingest/claims")
    public Map<String, Object> ingestClaims(
            @RequestHeader(value = "X-Tenant-Id", required = false) String tenantId,
            @RequestBody Map<String, Object> payload
    ) {
        String t = tenant(tenantId);
        List> data = extractMapList(payload.get("data"));
        return store.ingestClaims(t, data);
    }

    @PostMapping("/v1/ingest/fixtures")
    public Map<String, Object> ingestFixtures(@RequestHeader(value = "X-Tenant-Id", required = false) String tenantId) throws Exception {
        String t = tenant(tenantId);
        List> results = new ArrayList<>();
        for (String name : List.of("members_page_1.json", "members_page_2.json", "members_page_3.json")) {
            ClassPathResource res = new ClassPathResource("data/" + name);
            if (res.exists()) {
                try (InputStream is = res.getInputStream()) {
                    Map<String, Object> json = mapper.readValue(is, new TypeReference>() {});
                    List> data = extractMapList(json.get("data"));
                    Map<String, Object> r = new LinkedHashMap<>(
                            store.ingestMembers(t, Objects.toString(json.get("snapshot_date"), "2026-12-23"), data)
                    );
                    r.put("file", name);
                    results.add(r);
                }
            }
        }
        ClassPathResource claims = new ClassPathResource("data/recent_claims.json");
        if (claims.exists()) {
            try (InputStream is = claims.getInputStream()) {
                Map<String, Object> json = mapper.readValue(is, new TypeReference>() {});
                List> data = extractMapList(json.get("data"));
                Map<String, Object> r = new LinkedHashMap<>(store.ingestClaims(t, data));
                r.put("file", "recent_claims.json");
                results.add(r);
            }
        }
        return Map.of("tenant_id", t, "results", results);
    }

    @GetMapping("/v1/members/{mbrId}")
    public Map<String, Object> getMember(
            @RequestHeader(value = "X-Tenant-Id", required = false) String tenantId,
            @PathVariable String mbrId
    ) {
        String t = tenant(tenantId);
        Map<String, Object> row = store.member(t, mbrId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Member not found"));
        String status = Objects.toString(row.get("enrollment_status"), "active");
        boolean optOut = ((Number) row.get("opt_out")).intValue() != 0;
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("mbr_id", row.get("mbr_id"));
        out.put("care_manager", row.get("care_manager"));
        out.put("risk_level", row.get("risk_level"));
        out.put("preferred_language", row.get("preferred_language"));
        out.put("phone_callable", ((Number) row.get("phone_callable")).intValue() != 0);
        out.put("enrollment_status", status);
        out.put("opt_out", optOut);
        out.put("callable", !"deceased".equalsIgnoreCase(status) && !optOut);
        out.put("open_gaps_json", row.get("open_gaps_json"));
        out.put("closed_gaps_json", row.get("closed_gaps_json"));
        out.put("last_contact_at", row.get("last_contact_at"));
        out.put("priority_score", row.get("priority_score"));
        return out;
    }

    @GetMapping("/v1/members")
    public Map<String, Object> listMembers(
            @RequestHeader(value = "X-Tenant-Id", required = false) String tenantId,
            @RequestParam(required = false) String care_manager,
            @RequestParam(defaultValue = "50") int limit
    ) {
        String t = tenant(tenantId);
        List> items = store.members(t, care_manager, Math.min(Math.max(limit, 1), 200));
        return Map.of("tenant_id", t, "count", items.size(), "items", items);
    }

    @GetMapping("/v1/worklist")
    public Map<String, Object> worklist(
            @RequestHeader(value = "X-Tenant-Id", required = false) String tenantId,
            @RequestParam String care_manager,
            @RequestParam(defaultValue = "50") int limit
    ) {
        String t = tenant(tenantId);
        List> items = store.worklist(t, care_manager, Math.min(Math.max(limit, 1), 200));
        return Map.of("tenant_id", t, "care_manager", care_manager, "count", items.size(), "items", items);
    }

    @PostMapping("/v1/outcomes")
    public Map<String, Object> postOutcome(
            @RequestHeader(value = "X-Tenant-Id", required = false) String tenantId,
            @RequestBody Map<String, Object> body
    ) {
        String t = tenant(tenantId);
        if (!store.recordOutcome(t, body)) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Member not found for tenant");
        }
        return Map.of("status", "recorded", "tenant_id", t);
    }

    @GetMapping("/v1/admin/status")
    public Map<String, Object> adminStatus(@RequestHeader(value = "X-Tenant-Id", required = false) String tenantId) {
        return store.adminStatus(tenant(tenantId));
    }

    @GetMapping(value = "/metrics", produces = MediaType.TEXT_PLAIN_VALUE)
    public String metrics() {
        return store.prometheusMetrics();
    }

    @SuppressWarnings("unchecked")
    private List> extractMapList(Object raw) {
        if (!(raw instanceof List<?> list)) {
            return List.of();
        }
        List> out = new ArrayList<>(list.size());
        for (Object item : list) {
            if (item instanceof Map<?, ?> map) {
                out.add((Map<String, Object>) map);
            }
        }
        return out;
    }
}
