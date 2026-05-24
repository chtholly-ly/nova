package com.example.shortvideo.recommendation;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Component
public class RecommendationModelClient {
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;
    private final boolean enabled;
    private final String baseUrl;
    private final Duration timeout;

    public RecommendationModelClient(
            ObjectMapper objectMapper,
            @Value("${app.recommendation.model-service.enabled:true}") boolean enabled,
            @Value("${app.recommendation.model-service.base-url:http://127.0.0.1:18080}") String baseUrl,
            @Value("${app.recommendation.model-service.timeout-ms:1500}") long timeoutMs) {
        this.objectMapper = objectMapper;
        this.enabled = enabled;
        this.baseUrl = trimTrailingSlash(baseUrl);
        this.timeout = Duration.ofMillis(timeoutMs);
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(this.timeout)
                .build();
    }

    public List<String> rank(String userId, List<String> candidateVideoIds) {
        List<ScoredVideo> candidates = new ArrayList<>();
        for (int i = 0; i < candidateVideoIds.size(); i++) {
            double score = candidateVideoIds.size() - i;
            candidates.add(new ScoredVideo(candidateVideoIds.get(i), score, "legacy"));
        }
        return fineRank(userId, candidates, candidateVideoIds.size()).stream()
                .map(ScoredVideo::videoId)
                .toList();
    }

    public List<ScoredVideo> coarseRank(String userId, List<ScoredVideo> candidates, int topN) {
        List<ScoredVideo> ranked = requestRank("/rank/mmoe", userId, candidates, topN);
        return ranked.isEmpty() ? fallbackRank(userId, candidates, topN, "mmoe-fallback") : ranked;
    }

    public List<ScoredVideo> fineRank(String userId, List<ScoredVideo> candidates, int topN) {
        List<ScoredVideo> ranked = requestRank("/rank/kuairand", userId, candidates, topN);
        return ranked.isEmpty() ? fallbackRank(userId, candidates, topN, "kuairand-fallback") : ranked;
    }

    private List<ScoredVideo> requestRank(String path, String userId, List<ScoredVideo> candidates, int topN) {
        if (!enabled || candidates.isEmpty()) {
            return List.of();
        }
        try {
            Map<String, Object> payload = new LinkedHashMap<>();
            payload.put("userId", userId);
            payload.put("topN", topN);
            payload.put("candidates", candidates.stream()
                    .map(item -> Map.of(
                            "videoId", item.videoId(),
                            "score", item.score(),
                            "source", item.source()))
                    .toList());
            String body = objectMapper.writeValueAsString(payload);
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(baseUrl + path))
                    .timeout(timeout)
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                    .build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                return List.of();
            }
            return parseRankResponse(response.body(), topN);
        } catch (IOException | InterruptedException | IllegalArgumentException ex) {
            if (ex instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return List.of();
        }
    }

    private List<ScoredVideo> parseRankResponse(String body, int topN) throws IOException {
        JsonNode items = objectMapper.readTree(body).path("items");
        if (!items.isArray()) {
            return List.of();
        }
        List<ScoredVideo> ranked = new ArrayList<>();
        for (JsonNode item : items) {
            String videoId = item.path("videoId").asText("");
            if (videoId.isBlank()) {
                continue;
            }
            double score = item.path("score").asDouble(0d);
            String source = item.path("source").asText("model");
            ranked.add(new ScoredVideo(videoId, score, source));
            if (ranked.size() >= topN) {
                break;
            }
        }
        return ranked;
    }

    private List<ScoredVideo> fallbackRank(String userId, List<ScoredVideo> candidates, int topN, String source) {
        return candidates.stream()
                .map(item -> item.withScore(item.score() + stableJitter(userId, item.videoId()), source))
                .sorted(Comparator.comparingDouble(ScoredVideo::score).reversed())
                .limit(topN)
                .toList();
    }

    private double stableJitter(String userId, String videoId) {
        int hash = Math.abs((String.valueOf(userId) + ":" + videoId).hashCode());
        return (hash % 1000) / 10000.0;
    }

    private String trimTrailingSlash(String value) {
        if (value == null || value.isBlank()) {
            return "http://127.0.0.1:18080";
        }
        String trimmed = value.trim();
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed;
    }
}
