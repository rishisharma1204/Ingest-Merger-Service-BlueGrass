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

    private static final String TENANT_HEADER = "X-Tenant-Id";
    private static final String DEFAULT_SNAPSHOT_DATE = "2026-12-23";
    private static final int MAX_LIMIT = 200;

    private final Store store;
    private final ObjectMapper mapper;

    public ApiController(Store store, ObjectMapper mapper) {
        this.store = Objects.requireNonNull(store, "store must not be null");
        this.mapper = Objects.requireNonNull(mapper, "mapper must not be null");
    }

    private String tenant(String header) {
        if (header == null || header.isBlank()) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Missing " + TENANT_HEADER + " header"
            );
        }

        String tenantId = header.trim();

        if (tenantId.length() > 128) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Invalid " + TENANT_HEADER + " header"
            );
        }

        return tenantId;
    }

    private int boundedLimit(int limit) {
        return Math.min(Math.max(limit, 1), MAX_LIMIT);
    }

    @GetMapping("/healthz")
    public Map<String, String> healthz() {
        return Map.of("status", "ok");
    }

    @GetMapping("/readyz")
    public ResponseEntity<Map<String, String>> readyz() {
        try {
            store.isReady();

            return ResponseEntity.ok(
                    Map.of("status", "ready")
            );

        } catch (Exception e) {
            return ResponseEntity
                    .status(HttpStatus.SERVICE_UNAVAILABLE)
                    .body(Map.of("status", "not_ready"));
        }
    }

    @PostMapping("/v1/ingest/members")
    public Map<String, Object> ingestMembers(
            @RequestHeader(
                    value = TENANT_HEADER,
                    required = false
            ) String tenantId,

            @RequestBody(required = false)
            Map<String, Object> payload
    ) {

        String tenant = tenant(tenantId);
        Map<String, Object> body = requirePayload(payload);

        String snapshotDate = Objects.toString(
                body.get("snapshot_date"),
                DEFAULT_SNAPSHOT_DATE
        );

        List<Map<String, Object>> data =
                extractMapList(body.get("data"));

        return store.ingestMembers(
                tenant,
                snapshotDate,
                data
        );
    }

    @PostMapping("/v1/ingest/claims")
    public Map<String, Object> ingestClaims(
            @RequestHeader(
                    value = TENANT_HEADER,
                    required = false
            ) String tenantId,

            @RequestBody(required = false)
            Map<String, Object> payload
    ) {

        String tenant = tenant(tenantId);
        Map<String, Object> body = requirePayload(payload);

        List<Map<String, Object>> data =
                extractMapList(body.get("data"));

        return store.ingestClaims(
                tenant,
                data
        );
    }

    @PostMapping("/v1/ingest/fixtures")
    public Map<String, Object> ingestFixtures(
            @RequestHeader(
                    value = TENANT_HEADER,
                    required = false
            ) String tenantId
    ) throws Exception {

        String tenant = tenant(tenantId);

        List<Map<String, Object>> results =
                new ArrayList<>();

        for (String name : List.of(
                "members_page_1.json",
                "members_page_2.json",
                "members_page_3.json"
        )) {

            ClassPathResource resource =
                    new ClassPathResource("data/" + name);

            if (!resource.exists()) {
                continue;
            }

            try (InputStream input = resource.getInputStream()) {

                Map<String, Object> json = mapper.readValue(
                        input,
                        new TypeReference<Map<String, Object>>() {}
                );

                String snapshotDate = Objects.toString(
                        json.get("snapshot_date"),
                        DEFAULT_SNAPSHOT_DATE
                );

                List<Map<String, Object>> data =
                        extractMapList(json.get("data"));

                Map<String, Object> result =
                        new LinkedHashMap<>(
                                store.ingestMembers(
                                        tenant,
                                        snapshotDate,
                                        data
                                )
                        );

                result.put("file", name);
                results.add(result);
            }
        }

        ClassPathResource claimsResource =
                new ClassPathResource("data/recent_claims.json");

        if (claimsResource.exists()) {

            try (InputStream input =
                         claimsResource.getInputStream()) {

                Map<String, Object> json = mapper.readValue(
                        input,
                        new TypeReference<Map<String, Object>>() {}
                );

                List<Map<String, Object>> data =
                        extractMapList(json.get("data"));

                Map<String, Object> result =
                        new LinkedHashMap<>(
                                store.ingestClaims(
                                        tenant,
                                        data
                                )
                        );

                result.put("file", "recent_claims.json");
                results.add(result);
            }
        }

        return Map.of(
                "tenant_id", tenant,
                "results", results
        );
    }

    @GetMapping("/v1/members/{mbrId}")
    public Map<String, Object> getMember(
            @RequestHeader(
                    value = TENANT_HEADER,
                    required = false
            ) String tenantId,

            @PathVariable String mbrId
    ) {

        String tenant = tenant(tenantId);

        Map<String, Object> row = store.member(
                tenant,
                mbrId
        ).orElseThrow(() ->
                new ResponseStatusException(
                        HttpStatus.NOT_FOUND,
                        "Member not found"
                )
        );

        String status = Objects.toString(
                row.get("enrollment_status"),
                "active"
        );

        boolean optOut = asBoolean(row.get("opt_out"));
        boolean deceased = "deceased".equalsIgnoreCase(status);

        Map<String, Object> response =
                new LinkedHashMap<>();

        response.put("mbr_id", row.get("mbr_id"));
        response.put("care_manager", row.get("care_manager"));
        response.put("risk_level", row.get("risk_level"));
        response.put("preferred_language", row.get("preferred_language"));

        response.put(
                "phone_callable",
                asBoolean(row.get("phone_callable"))
        );

        response.put("enrollment_status", status);
        response.put("opt_out", optOut);
        response.put("callable", !deceased && !optOut);

        response.put("open_gaps_json", row.get("open_gaps_json"));
        response.put("closed_gaps_json", row.get("closed_gaps_json"));
        response.put("last_contact_at", row.get("last_contact_at"));
        response.put("priority_score", row.get("priority_score"));

        return response;
    }

    @GetMapping("/v1/members")
    public Map<String, Object> listMembers(
            @RequestHeader(
                    value = TENANT_HEADER,
                    required = false
            ) String tenantId,

            @RequestParam(required = false)
            String care_manager,

            @RequestParam(defaultValue = "50")
            int limit
    ) {

        String tenant = tenant(tenantId);

        List<Map<String, Object>> items =
                store.members(
                        tenant,
                        care_manager,
                        boundedLimit(limit)
                );

        return Map.of(
                "tenant_id", tenant,
                "count", items.size(),
                "items", items
        );
    }

    @GetMapping("/v1/worklist")
    public Map<String, Object> worklist(
            @RequestHeader(
                    value = TENANT_HEADER,
                    required = false
            ) String tenantId,

            @RequestParam
            String care_manager,

            @RequestParam(defaultValue = "50")
            int limit
    ) {

        String tenant = tenant(tenantId);

        if (care_manager == null || care_manager.isBlank()) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "care_manager must not be blank"
            );
        }

        List<Map<String, Object>> items =
                store.worklist(
                        tenant,
                        care_manager.trim(),
                        boundedLimit(limit)
                );

        return Map.of(
                "tenant_id", tenant,
                "care_manager", care_manager.trim(),
                "count", items.size(),
                "items", items
        );
    }

    @PostMapping("/v1/outcomes")
    public Map<String, Object> postOutcome(
            @RequestHeader(
                    value = TENANT_HEADER,
                    required = false
            ) String tenantId,

            @RequestBody(required = false)
            Map<String, Object> body
    ) {

        String tenant = tenant(tenantId);
        Map<String, Object> payload = requirePayload(body);

        if (!store.recordOutcome(tenant, payload)) {
            throw new ResponseStatusException(
                    HttpStatus.NOT_FOUND,
                    "Member not found for tenant"
            );
        }

        return Map.of(
                "status", "recorded",
                "tenant_id", tenant
        );
    }

    @GetMapping("/v1/admin/status")
    public Map<String, Object> adminStatus(
            @RequestHeader(
                    value = TENANT_HEADER,
                    required = false
            ) String tenantId
    ) {

        return store.adminStatus(tenant(tenantId));
    }

    @GetMapping(
            value = "/metrics",
            produces = MediaType.TEXT_PLAIN_VALUE
    )
    public String metrics() {
        return store.prometheusMetrics();
    }

    private Map<String, Object> requirePayload(
            Map<String, Object> payload
    ) {

        if (payload == null) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "Request body must be a JSON object"
            );
        }

        return payload;
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> extractMapList(
            Object raw
    ) {

        if (!(raw instanceof List<?> list)) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "'data' must be a JSON array"
            );
        }

        List<Map<String, Object>> result =
                new ArrayList<>(list.size());

        for (int i = 0; i < list.size(); i++) {

            Object item = list.get(i);

            if (!(item instanceof Map<?, ?> map)) {
                throw new ResponseStatusException(
                        HttpStatus.BAD_REQUEST,
                        "Invalid item at data[" + i +
                                "]: expected a JSON object"
                );
            }

            result.add((Map<String, Object>) map);
        }

        return result;
    }

    private boolean asBoolean(Object value) {

        if (value instanceof Boolean bool) {
            return bool;
        }

        if (value instanceof Number number) {
            return number.intValue() != 0;
        }

        if (value instanceof String string) {
            return "true".equalsIgnoreCase(string)
                    || "1".equals(string)
                    || "yes".equalsIgnoreCase(string)
                    || "y".equalsIgnoreCase(string);
        }

        return false;
    }
}
