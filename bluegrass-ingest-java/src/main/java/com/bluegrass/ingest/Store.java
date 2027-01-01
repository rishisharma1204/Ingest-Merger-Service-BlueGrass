
package com.bluegrass.ingest;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.regex.Pattern;

@Repository
public class Store {

    private static final Pattern E164_PATTERN = Pattern.compile("^\\+[1-9]\\d{7,14}$");
    private static final TypeReference<List<String>> STRING_LIST = new TypeReference<>() {};

    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper = new ObjectMapper();

    public Store(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
        initSchema();
    }

    private void initSchema() {
        jdbc.execute("""
                CREATE TABLE IF NOT EXISTS seen_events (
                    tenant_id VARCHAR(128) NOT NULL,
                    source_type VARCHAR(64) NOT NULL,
                    event_key VARCHAR(256) NOT NULL,
                    payload_hash VARCHAR(64) NOT NULL,
                    PRIMARY KEY (tenant_id, source_type, event_key)
                )
                """);

        jdbc.execute("""
                CREATE TABLE IF NOT EXISTS dead_letters (
                    id IDENTITY PRIMARY KEY,
                    tenant_id VARCHAR(128) NOT NULL,
                    source_type VARCHAR(64) NOT NULL,
                    mbr_id VARCHAR(128),
                    reason VARCHAR(128) NOT NULL,
                    raw_json CLOB
                )
                """);

        jdbc.execute("""
                CREATE TABLE IF NOT EXISTS golden_members (
                    tenant_id VARCHAR(128) NOT NULL,
                    mbr_id VARCHAR(128) NOT NULL,
                    care_manager VARCHAR(128),
                    enrollment_status VARCHAR(64) DEFAULT 'active',
                    opt_out INT DEFAULT 0,
                    phone_callable INT DEFAULT 1,
                    phone_e164 VARCHAR(20),
                    preferred_language VARCHAR(16) DEFAULT 'en',
                    snapshot_date VARCHAR(32),
                    open_gaps_json CLOB DEFAULT '[]',
                    closed_gaps_json CLOB DEFAULT '[]',
                    priority_score INT DEFAULT 0,
                    PRIMARY KEY (tenant_id, mbr_id)
                )
                """);

        jdbc.execute("ALTER TABLE golden_members ADD COLUMN IF NOT EXISTS phone_e164 VARCHAR(20)");
        jdbc.execute("ALTER TABLE golden_members ADD COLUMN IF NOT EXISTS preferred_language VARCHAR(16) DEFAULT 'en'");
    }

    public Map<String, Object> ingestMembers(String tenantId, String sourceType, List<Map<String, Object>> rows, String defaultSnapshotDate) {
        String snapDate = (defaultSnapshotDate == null || defaultSnapshotDate.isBlank()) ? "2026-12-23" : defaultSnapshotDate;
        int received = rows == null ? 0 : rows.size();
        int applied = 0;
        int duplicates = 0;
        int deadLettered = 0;

        if (rows == null) {
            return summary(received, applied, duplicates, deadLettered);
        }

        for (Map<String, Object> row : rows) {
            String mbrId = str(row.get("mbr_id"));
            if (mbrId.isBlank()) {
                recordDeadLetter(tenantId, sourceType, null, "MISSING_MBR_ID", row);
                deadLettered++;
                continue;
            }

            String eventKey = firstNonBlank(str(row.get("event_id")), mbrId + ":" + snapDate);
            String payloadHash = sha256(toJson(row));
            if (isDuplicate(tenantId, sourceType, eventKey, payloadHash)) {
                duplicates++;
                continue;
            }

            OptOutParse optOutResult = parseOptOut(row.get("outreach_opt_out"), row.get("opt_out"));
            if (optOutResult.ambiguous) {
                recordDeadLetter(tenantId, sourceType, mbrId, "AMBIGUOUS_OPT_OUT_FAIL_CLOSED", row);
                deadLettered++;
                continue;
            }

            String careManager = str(row.get("care_manager"));
            String enrollmentStatus = firstNonBlank(str(row.get("enrollment_status")), "active");
            int phoneCallable = parseIntDefault(row.get("phone_callable"), 1);
            String phoneE164 = normalizeE164(row.get("phone"));
            String preferredLanguage = normalizeLanguage(row.get("preferred_language"));

            List<String> incomingOpen = stringList(row.get("open_gaps"));
            ExistingMember existing = loadExisting(tenantId, mbrId);

            Set<String> closedSet = new LinkedHashSet<>(existing.closedGaps);
            Set<String> openSet = new LinkedHashSet<>(incomingOpen);
            openSet.removeAll(closedSet);

            int priorityScore = computePriorityScore(openSet, enrollmentStatus, optOutResult.value);

            if (!existing.exists) {
                jdbc.update("""
                        INSERT INTO golden_members (
                            tenant_id, mbr_id, care_manager, enrollment_status, opt_out,
                            phone_callable, phone_e164, preferred_language, snapshot_date,
                            open_gaps_json, closed_gaps_json, priority_score
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        tenantId, mbrId, careManager, enrollmentStatus, optOutResult.value,
                        phoneCallable, phoneE164, preferredLanguage, snapDate,
                        toJson(new ArrayList<>(openSet)), toJson(new ArrayList<>(closedSet)), priorityScore
                );
            } else {
                String mergedPhone = phoneE164 != null ? phoneE164 : existing.phoneE164;
                String mergedLang = hasExplicitLanguage(row.get("preferred_language")) ? preferredLanguage : existing.preferredLanguage;
                jdbc.update("""
                        UPDATE golden_members
                        SET care_manager = ?,
                            enrollment_status = ?,
                            opt_out = ?,
                            phone_callable = ?,
                            phone_e164 = ?,
                            preferred_language = ?,
                            snapshot_date = ?,
                            open_gaps_json = ?,
                            closed_gaps_json = ?,
                            priority_score = ?
                        WHERE tenant_id = ? AND mbr_id = ?
                        """,
                        careManager, enrollmentStatus, optOutResult.value,
                        phoneCallable, mergedPhone, mergedLang, snapDate,
                        toJson(new ArrayList<>(openSet)), toJson(new ArrayList<>(closedSet)), priorityScore,
                        tenantId, mbrId
                );
            }

            markSeen(tenantId, sourceType, eventKey, payloadHash);
            applied++;
        }

        return summary(received, applied, duplicates, deadLettered);
    }

    public Map<String, Object> ingestClaims(String tenantId, String sourceType, List<Map<String, Object>> claims) {
        int received = claims == null ? 0 : claims.size();
        int applied = 0;
        int duplicates = 0;
        int deadLettered = 0;
        int gapsClosed = 0;

        if (claims == null) {
            Map<String, Object> out = summary(0, 0, 0, 0);
            out.put("gaps_closed", 0);
            return out;
        }

        for (Map<String, Object> claim : claims) {
            String mbrId = str(claim.get("mbr_id"));
            if (mbrId.isBlank()) {
                recordDeadLetter(tenantId, sourceType, null, "MISSING_MBR_ID", claim);
                deadLettered++;
                continue;
            }

            String eventKey = firstNonBlank(str(claim.get("claim_id")), mbrId + ":" + sha256(toJson(claim)));
            String payloadHash = sha256(toJson(claim));
            if (isDuplicate(tenantId, sourceType, eventKey, payloadHash)) {
                duplicates++;
                continue;
            }

            ExistingMember existing = loadExisting(tenantId, mbrId);
            if (!existing.exists) {
                recordDeadLetter(tenantId, sourceType, mbrId, "MEMBER_NOT_FOUND", claim);
                deadLettered++;
                continue;
            }

            String note = str(claim.get("note")).toLowerCase(Locale.ROOT);
            List<String> gapCodes = stringList(claim.get("gap_codes"));
            if (gapCodes.isEmpty() && !str(claim.get("gap_code")).isBlank()) {
                gapCodes = List.of(str(claim.get("gap_code")));
            }

            Set<String> openSet = new LinkedHashSet<>(existing.openGaps);
            Set<String> closedSet = new LinkedHashSet<>(existing.closedGaps);

            if ("closes_gap".equals(note) || !gapCodes.isEmpty()) {
                for (String code : gapCodes) {
                    String norm = code.trim().toUpperCase(Locale.ROOT);
                    if (openSet.remove(norm)) {
                        closedSet.add(norm);
                        gapsClosed++;
                    }
                }
            }

            int priorityScore = computePriorityScore(openSet, existing.enrollmentStatus, existing.optOut);
            jdbc.update("""
                    UPDATE golden_members
                    SET open_gaps_json = ?, closed_gaps_json = ?, priority_score = ?
                    WHERE tenant_id = ? AND mbr_id = ?
                    """,
                    toJson(new ArrayList<>(openSet)), toJson(new ArrayList<>(closedSet)), priorityScore,
                    tenantId, mbrId
            );

            markSeen(tenantId, sourceType, eventKey, payloadHash);
            applied++;
        }

        Map<String, Object> out = summary(received, applied, duplicates, deadLettered);
        out.put("gaps_closed", gapsClosed);
        return out;
    }

    public List<Map<String, Object>> listMembers(String tenantId, int limit) {
        return jdbc.queryForList(
                "SELECT mbr_id, care_manager, enrollment_status, opt_out, phone_callable, phone_e164, preferred_language, snapshot_date, priority_score " +
                        "FROM golden_members WHERE tenant_id = ? ORDER BY priority_score DESC, mbr_id ASC LIMIT ?",
                tenantId, Math.max(1, limit)
        );
    }

    public List<Map<String, Object>> worklist(String tenantId, String careManager, int limit) {
        String sql = """
                SELECT mbr_id, care_manager, enrollment_status, phone_callable, phone_e164, preferred_language, open_gaps_json, priority_score
                FROM golden_members
                WHERE tenant_id = ?
                  AND opt_out = 0
                  AND LOWER(COALESCE(enrollment_status, '')) <> 'deceased'
                """ + ((careManager != null && !careManager.isBlank()) ? " AND care_manager = ?" : "") + """
                ORDER BY priority_score DESC, mbr_id ASC
                LIMIT ?
                """;
        if (careManager != null && !careManager.isBlank()) {
            return jdbc.queryForList(sql, tenantId, careManager, Math.max(1, limit));
        }
        return jdbc.queryForList(sql, tenantId, Math.max(1, limit));
    }

    public Map<String, Object> exportNorthstarSms(String tenantId, String careManager, Integer limit) {
        String sql = "SELECT mbr_id, care_manager, enrollment_status, opt_out, phone_callable, phone_e164, preferred_language, priority_score " +
                "FROM golden_members WHERE tenant_id = ?" +
                ((careManager != null && !careManager.isBlank()) ? " AND care_manager = ?" : "") +
                " ORDER BY priority_score DESC, mbr_id ASC";
        List<Map<String, Object>> rows = (careManager != null && !careManager.isBlank())
                ? jdbc.queryForList(sql, tenantId, careManager)
                : jdbc.queryForList(sql, tenantId);

        int optedOut = 0;
        int deceased = 0;
        int notCallable = 0;
        int badPhone = 0;
        List<Map<String, Object>> exported = new ArrayList<>();

        for (Map<String, Object> r : rows) {
            int opt = intVal(r, "opt_out", 0);
            int callable = intVal(r, "phone_callable", 0);
            String status = str(val(r, "enrollment_status")).trim().toLowerCase(Locale.ROOT);
            String phoneE164 = normalizeE164(val(r, "phone_e164"));
            String lang = normalizeLanguage(val(r, "preferred_language"));

            if (opt != 0) {
                optedOut++;
                continue;
            }
            if ("deceased".equals(status)) {
                deceased++;
                continue;
            }
            if (callable == 0) {
                notCallable++;
                continue;
            }
            if (phoneE164 == null) {
                badPhone++;
                continue;
            }

            Map<String, Object> item = new LinkedHashMap<>();
            item.put("mbr_id", val(r, "mbr_id"));
            item.put("phone", phoneE164);
            item.put("preferred_language", lang);
            item.put("priority_score", intVal(r, "priority_score", 0));
            exported.add(item);
        }

        if (limit != null && limit > 0 && exported.size() > limit) {
            exported = new ArrayList<>(exported.subList(0, limit));
        }

        Map<String, Integer> excludedByReason = new LinkedHashMap<>();
        excludedByReason.put("opted_out", optedOut);
        excludedByReason.put("deceased", deceased);
        excludedByReason.put("phone_not_callable", notCallable);
        excludedByReason.put("missing_or_invalid_phone", badPhone);

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("tenant_id", tenantId);
        out.put("channel", "sms");
        out.put("vendor", "northstar_careos");
        out.put("exported_count", exported.size());
        out.put("excluded_total", optedOut + deceased + notCallable + badPhone);
        out.put("excluded_by_reason", excludedByReason);
        out.put("items", exported);
        return out;
    }

    public Map<String, Object> exportCareManagerMail(String tenantId, String careManager, Integer limit) {
        String sql = "SELECT mbr_id, care_manager, enrollment_status, opt_out, phone_callable, phone_e164, preferred_language, open_gaps_json, priority_score " +
                "FROM golden_members WHERE tenant_id = ?" +
                ((careManager != null && !careManager.isBlank()) ? " AND care_manager = ?" : "") +
                " ORDER BY priority_score DESC, mbr_id ASC";
        List<Map<String, Object>> rows = (careManager != null && !careManager.isBlank())
                ? jdbc.queryForList(sql, tenantId, careManager)
                : jdbc.queryForList(sql, tenantId);

        List<Map<String, Object>> fallback = new ArrayList<>();
        for (Map<String, Object> r : rows) {
            int opt = intVal(r, "opt_out", 0);
            String status = str(val(r, "enrollment_status")).trim().toLowerCase(Locale.ROOT);
            int callable = intVal(r, "phone_callable", 0);
            String phoneE164 = normalizeE164(val(r, "phone_e164"));

            if (opt != 0 || "deceased".equals(status)) {
                continue;
            }
            if (phoneE164 == null || callable == 0) {
                Map<String, Object> item = new LinkedHashMap<>();
                item.put("mbr_id", val(r, "mbr_id"));
                item.put("care_manager", val(r, "care_manager"));
                item.put("preferred_language", normalizeLanguage(val(r, "preferred_language")));
                item.put("reason", phoneE164 == null ? "missing_or_invalid_phone" : "phone_not_callable");
                item.put("priority_score", intVal(r, "priority_score", 0));
                fallback.add(item);
            }
        }

        if (limit != null && limit > 0 && fallback.size() > limit) {
            fallback = new ArrayList<>(fallback.subList(0, limit));
        }

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("tenant_id", tenantId);
        out.put("channel", "care_manager_mail");
        out.put("count", fallback.size());
        out.put("items", fallback);
        return out;
    }

    public Map<String, Object> adminStatus(String tenantId) {
        Integer total = jdbc.queryForObject("SELECT COUNT(*) FROM golden_members WHERE tenant_id = ?", Integer.class, tenantId);
        Integer callable = jdbc.queryForObject(
                "SELECT COUNT(*) FROM golden_members WHERE tenant_id = ? AND opt_out = 0 AND LOWER(COALESCE(enrollment_status, '')) <> 'deceased'",
                Integer.class, tenantId
        );
        Integer deadLetters = jdbc.queryForObject("SELECT COUNT(*) FROM dead_letters WHERE tenant_id = ?", Integer.class, tenantId);
        Integer seenEvents = jdbc.queryForObject("SELECT COUNT(*) FROM seen_events WHERE tenant_id = ?", Integer.class, tenantId);

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("tenant_id", tenantId);
        out.put("total_members", total == null ? 0 : total);
        out.put("callable_members", callable == null ? 0 : callable);
        out.put("suppressed_members", (total == null ? 0 : total) - (callable == null ? 0 : callable));
        out.put("dead_letters", deadLetters == null ? 0 : deadLetters);
        out.put("seen_events", seenEvents == null ? 0 : seenEvents);
        return out;
    }

    public static String normalizeE164(Object raw) {
        if (raw == null) return null;
        String s = raw.toString().trim();
        if (s.isEmpty()) return null;
        if (s.startsWith("+")) {
            String digits = "+" + s.substring(1).replaceAll("[^0-9]", "");
            return E164_PATTERN.matcher(digits).matches() ? digits : null;
        }
        String digitsOnly = s.replaceAll("[^0-9]", "");
        if (digitsOnly.length() == 10) {
            String candidate = "+1" + digitsOnly;
            return E164_PATTERN.matcher(candidate).matches() ? candidate : null;
        }
        if (digitsOnly.length() == 11 && digitsOnly.startsWith("1")) {
            String candidate = "+" + digitsOnly;
            return E164_PATTERN.matcher(candidate).matches() ? candidate : null;
        }
        return null;
    }

    public static String normalizeLanguage(Object raw) {
        if (raw == null) return "en";
        String s = raw.toString().trim().toLowerCase(Locale.ROOT);
        if (s.isEmpty() || "unknown".equals(s) || "null".equals(s)) return "en";
        if (s.startsWith("es") || s.contains("spanish")) return "es";
        if (s.startsWith("en") || s.contains("english")) return "en";
        return s.length() <= 8 ? s : "en";
    }

    private boolean hasExplicitLanguage(Object raw) {
        if (raw == null) return false;
        String s = raw.toString().trim();
        return !s.isEmpty() && !"null".equalsIgnoreCase(s);
    }

    private ExistingMember loadExisting(String tenantId, String mbrId) {
        List<Map<String, Object>> rows = jdbc.queryForList(
                "SELECT enrollment_status, opt_out, phone_e164, preferred_language, open_gaps_json, closed_gaps_json " +
                        "FROM golden_members WHERE tenant_id = ? AND mbr_id = ?",
                tenantId, mbrId
        );
        if (rows.isEmpty()) {
            return new ExistingMember(false, "active", 0, null, "en", List.of(), List.of());
        }
        Map<String, Object> r = rows.get(0);
        return new ExistingMember(
                true,
                firstNonBlank(str(val(r, "enrollment_status")), "active"),
                intVal(r, "opt_out", 0),
                normalizeE164(val(r, "phone_e164")),
                normalizeLanguage(val(r, "preferred_language")),
                stringList(val(r, "open_gaps_json")),
                stringList(val(r, "closed_gaps_json"))
        );
    }

    private int computePriorityScore(Set<String> openGaps, String status, int optOut) {
        if (optOut != 0 || "deceased".equalsIgnoreCase(status)) return 0;
        return openGaps.size() * 100;
    }

    private boolean isDuplicate(String tenantId, String sourceType, String eventKey, String payloadHash) {
        List<Map<String, Object>> rows = jdbc.queryForList(
                "SELECT payload_hash FROM seen_events WHERE tenant_id = ? AND source_type = ? AND event_key = ?",
                tenantId, sourceType, eventKey
        );
        return !rows.isEmpty() && payloadHash.equals(str(val(rows.get(0), "payload_hash")));
    }

    private void markSeen(String tenantId, String sourceType, String eventKey, String payloadHash) {
        jdbc.update("""
                MERGE INTO seen_events (tenant_id, source_type, event_key, payload_hash)
                KEY (tenant_id, source_type, event_key)
                VALUES (?, ?, ?, ?)
                """, tenantId, sourceType, eventKey, payloadHash);
    }

    private void recordDeadLetter(String tenantId, String sourceType, String mbrId, String reason, Map<String, Object> raw) {
        jdbc.update(
                "INSERT INTO dead_letters (tenant_id, source_type, mbr_id, reason, raw_json) VALUES (?, ?, ?, ?, ?)",
                tenantId, sourceType, mbrId, reason, toJson(raw)
        );
    }

    private OptOutParse parseOptOut(Object outreachOptOut, Object optOut) {
        Object raw = outreachOptOut != null ? outreachOptOut : optOut;
        if (raw == null) return new OptOutParse(0, false);
        if (raw instanceof Boolean b) return new OptOutParse(b ? 1 : 0, false);
        if (raw instanceof Number n) {
            int v = n.intValue();
            if (v == 0 || v == 1) return new OptOutParse(v, false);
            return new OptOutParse(1, true);
        }
        String s = raw.toString().trim().toLowerCase(Locale.ROOT);
        if (s.isEmpty() || "0".equals(s) || "false".equals(s) || "no".equals(s)) return new OptOutParse(0, false);
        if ("1".equals(s) || "true".equals(s) || "yes".equals(s)) return new OptOutParse(1, false);
        return new OptOutParse(1, true);
    }

    private List<String> stringList(Object raw) {
        if (raw == null) return List.of();
        if (raw instanceof List<?> list) {
            List<String> out = new ArrayList<>();
            for (Object o : list) {
                if (o != null && !o.toString().isBlank()) out.add(o.toString().trim().toUpperCase(Locale.ROOT));
            }
            return out;
        }
        String s = raw.toString().trim();
        if (s.isEmpty() || "[]".equals(s)) return List.of();
        try {
            return mapper.readValue(s, STRING_LIST);
        } catch (Exception e) {
            return List.of();
        }
    }

    private Map<String, Object> summary(int received, int applied, int duplicates, int deadLettered) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("received", received);
        m.put("applied", applied);
        m.put("duplicates", duplicates);
        m.put("dead_lettered", deadLettered);
        return m;
    }

    private Object val(Map<String, Object> map, String key) {
        if (map.containsKey(key)) return map.get(key);
        return map.get(key.toUpperCase(Locale.ROOT));
    }

    private int intVal(Map<String, Object> map, String key, int def) {
        Object v = val(map, key);
        if (v instanceof Number n) return n.intValue();
        if (v == null) return def;
        try {
            return Integer.parseInt(v.toString().trim());
        } catch (Exception e) {
            return def;
        }
    }

    private int parseIntDefault(Object raw, int def) {
        if (raw instanceof Number n) return n.intValue();
        if (raw == null) return def;
        try {
            return Integer.parseInt(raw.toString().trim());
        } catch (Exception e) {
            return def;
        }
    }

    private String str(Object raw) {
        return raw == null ? "" : raw.toString().trim();
    }

    private String firstNonBlank(String a, String b) {
        return (a != null && !a.isBlank()) ? a : b;
    }

    private String toJson(Object obj) {
        try {
            return mapper.writeValueAsString(obj);
        } catch (Exception e) {
            return "{}";
        }
    }

    private String sha256(String s) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(s.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder();
            for (byte b : digest) sb.append(String.format("%02x", b));
            return sb.toString();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private record OptOutParse(int value, boolean ambiguous) {}

    private record ExistingMember(
            boolean exists,
            String enrollmentStatus,
            int optOut,
            String phoneE164,
            String preferredLanguage,
            List<String> openGaps,
            List<String> closedGaps
    ) {}
}
