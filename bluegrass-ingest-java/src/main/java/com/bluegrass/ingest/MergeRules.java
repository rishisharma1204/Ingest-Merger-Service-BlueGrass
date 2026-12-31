package com.bluegrass.ingest;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class MergeRules {
    private static final ObjectMapper CANONICAL_MAPPER = new ObjectMapper()
            .configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);

    private static final Map<String, Integer> RISK_WEIGHTS = Map.of(
            "Very High", 400,
            "High", 300,
            "Moderate", 200,
            "Low", 100
    );

    private static final Set<String> TRUTHY_OPT_OUT = Set.of("1", "y", "yes", "true", "t");
    private static final Set<String> FALSY_OPT_OUT = Set.of("0", "n", "no", "false", "f", "");

    private MergeRules() {}

    public record OptOutResult(boolean optOut, boolean valid) {}

    public static String sha256Canonical(Object payload) {
        try {
            String json = CANONICAL_MAPPER.writeValueAsString(payload);
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(json.getBytes(StandardCharsets.UTF_8));
            StringBuilder sb = new StringBuilder(digest.length * 2);
            for (byte b : digest) {
                sb.append(String.format("%02x", b));
            }
            return sb.toString();
        } catch (JsonProcessingException | NoSuchAlgorithmException e) {
            throw new IllegalStateException("Failed to hash payload", e);
        }
    }

    public static OptOutResult normalizeOptOut(Object raw) {
        if (raw instanceof Boolean b) {
            return new OptOutResult(b, true);
        }
        if (raw == null) {
            return new OptOutResult(false, true);
        }
        String token = raw.toString().trim().toLowerCase();
        if (TRUTHY_OPT_OUT.contains(token)) {
            return new OptOutResult(true, true);
        }
        if (FALSY_OPT_OUT.contains(token)) {
            return new OptOutResult(false, true);
        }
        return new OptOutResult(true, false);
    }

    public static boolean isPhoneCallable(Object phone) {
        if (!(phone instanceof String s)) {
            return false;
        }
        String digits = s.replaceAll("\\D", "");
        return digits.length() >= 10 && !digits.startsWith("000") && !"5550100".equals(digits);
    }

    public static int priorityScore(String riskLevel, List<String> openGaps, String lastContactAt) {
        int risk = RISK_WEIGHTS.getOrDefault(riskLevel == null ? "" : riskLevel, 50);
        int gapBonus = (openGaps == null ? 0 : openGaps.size()) * 25;
        int neverContactedBonus = (lastContactAt == null || lastContactAt.isBlank()) ? 30 : 0;
        return risk + gapBonus + neverContactedBonus;
    }
}