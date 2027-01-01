
package com.bluegrass.ingest;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@RestController
public class ApiController {

    private final Store store;
    private final boolean northstarSmsEnabled;

    public ApiController(
            Store store,
            @Value("${bluegrass.exports.northstar-sms.enabled:true}") boolean northstarSmsEnabled
    ) {
        this.store = store;
        this.northstarSmsEnabled = northstarSmsEnabled;
    }

    @GetMapping("/healthz")
    public Map<String, Object> healthz() {
        return Map.of("status", "ok");
    }

    @GetMapping("/readyz")
    public Map<String, Object> readyz() {
        return Map.of("status", "ready");
    }

    @GetMapping("/metrics")
    public String metrics() {
        return "# HELP bluegrass_up Service health\n# TYPE bluegrass_up gauge\nbluegrass_up 1\n";
    }

    @PostMapping("/v1/ingest/members")
    public ResponseEntity<?> ingestMembers(
            @RequestHeader(name = "X-Tenant-Id", required = false) String tenantId,
            @RequestParam(name = "snapshot_date", defaultValue = "2026-12-23") String snapshotDate,
            @RequestBody Map<String, Object> body
    ) {
        if (tenantId == null || tenantId.isBlank()) {
            return ResponseEntity.badRequest().body(Map.of("error", "Missing X-Tenant-Id"));
        }
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> members = (List<Map<String, Object>>) body.getOrDefault("members", List.of());
        return ResponseEntity.ok(store.ingestMembers(tenantId, "members", members, snapshotDate));
    }

    @PostMapping("/v1/ingest/claims")
    public ResponseEntity<?> ingestClaims(
            @RequestHeader(name = "X-Tenant-Id", required = false) String tenantId,
            @RequestBody Map<String, Object> body
    ) {
        if (tenantId == null || tenantId.isBlank()) {
            return ResponseEntity.badRequest().body(Map.of("error", "Missing X-Tenant-Id"));
        }
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> claims = (List<Map<String, Object>>) body.getOrDefault("claims", List.of());
        return ResponseEntity.ok(store.ingestClaims(tenantId, "claims", claims));
    }

    @GetMapping("/v1/members")
    public ResponseEntity<?> listMembers(
            @RequestHeader(name = "X-Tenant-Id", required = false) String tenantId,
            @RequestParam(name = "limit", defaultValue = "50") int limit
    ) {
        if (tenantId == null || tenantId.isBlank()) {
            return ResponseEntity.badRequest().body(Map.of("error", "Missing X-Tenant-Id"));
        }
        return ResponseEntity.ok(store.listMembers(tenantId, limit));
    }

    @GetMapping("/v1/worklist")
    public ResponseEntity<?> worklist(
            @RequestHeader(name = "X-Tenant-Id", required = false) String tenantId,
            @RequestParam(name = "care_manager", required = false) String careManager,
            @RequestParam(name = "limit", defaultValue = "50") int limit
    ) {
        if (tenantId == null || tenantId.isBlank()) {
            return ResponseEntity.badRequest().body(Map.of("error", "Missing X-Tenant-Id"));
        }
        return ResponseEntity.ok(store.worklist(tenantId, careManager, limit));
    }

    @GetMapping("/v1/admin/status")
    public ResponseEntity<?> adminStatus(
            @RequestHeader(name = "X-Tenant-Id", required = false) String tenantId
    ) {
        if (tenantId == null || tenantId.isBlank()) {
            return ResponseEntity.badRequest().body(Map.of("error", "Missing X-Tenant-Id"));
        }
        return ResponseEntity.ok(store.adminStatus(tenantId));
    }

    @GetMapping("/v1/exports/northstar-sms")
    public ResponseEntity<?> exportNorthstarSms(
            @RequestHeader(name = "X-Tenant-Id", required = false) String tenantId,
            @RequestParam(name = "format", defaultValue = "csv") String format,
            @RequestParam(name = "care_manager", required = false) String careManager,
            @RequestParam(name = "limit", required = false) Integer limit
    ) {
        if (tenantId == null || tenantId.isBlank()) {
            return ResponseEntity.badRequest().body(Map.of("error", "Missing X-Tenant-Id"));
        }
        if (!northstarSmsEnabled) {
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("error", "Northstar SMS export disabled"));
        }

        Map<String, Object> payload = store.exportNorthstarSms(tenantId, careManager, limit);
        if ("json".equalsIgnoreCase(format)) {
            return ResponseEntity.ok(payload);
        }

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> items = (List<Map<String, Object>>) payload.get("items");
        StringBuilder csv = new StringBuilder("mbr_id,phone,preferred_language,priority_score\n");
        for (Map<String, Object> item : items) {
            csv.append(csvEscape(item.get("mbr_id"))).append(',')
               .append(csvEscape(item.get("phone"))).append(',')
               .append(csvEscape(item.get("preferred_language"))).append(',')
               .append(csvEscape(item.get("priority_score"))).append('\n');
        }

        return ResponseEntity.ok()
                .header("Content-Type", "text/csv; charset=utf-8")
                .header("Content-Disposition", "attachment; filename=\"northstar_sms_" + tenantId + ".csv\"")
                .header("X-Export-Count", String.valueOf(payload.get("exported_count")))
                .header("X-Excluded-Total", String.valueOf(payload.get("excluded_total")))
                .body(csv.toString());
    }

    @GetMapping("/v1/exports/care-manager-mail")
    public ResponseEntity<?> exportCareManagerMail(
            @RequestHeader(name = "X-Tenant-Id", required = false) String tenantId,
            @RequestParam(name = "care_manager", required = false) String careManager,
            @RequestParam(name = "limit", required = false) Integer limit
    ) {
        if (tenantId == null || tenantId.isBlank()) {
            return ResponseEntity.badRequest().body(Map.of("error", "Missing X-Tenant-Id"));
        }
        return ResponseEntity.ok(store.exportCareManagerMail(tenantId, careManager, limit));
    }

    private String csvEscape(Object value) {
        String s = value == null ? "" : value.toString();
        if (s.contains(",") || s.contains("\"") || s.contains("\n")) {
            return "\"" + s.replace("\"", "\"\"") + "\"";
        }
        return s;
    }
}
