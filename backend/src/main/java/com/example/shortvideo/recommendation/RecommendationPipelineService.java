package com.example.shortvideo.recommendation;

import com.example.shortvideo.service.VideoCatalogService;
import jakarta.annotation.PreDestroy;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;
import java.util.function.Supplier;

@Service
public class RecommendationPipelineService {
    private static final int RECALL_LIMIT = 100;
    private static final int COARSE_LIMIT = 50;
    private static final int FINE_LIMIT = 20;
    private static final int FINAL_LIMIT = 20;
    private static final Duration RESULT_TTL = Duration.ofMinutes(30);
    private static final long MIN_REFRESH_INTERVAL_MS = 20_000L;

    private final StringRedisTemplate redisTemplate;
    private final JdbcTemplate jdbcTemplate;
    private final RecommendationModelClient modelClient;
    private final VideoCatalogService videoCatalogService;
    private final ExecutorService refreshExecutor = Executors.newSingleThreadExecutor(runnable -> {
        Thread thread = new Thread(runnable, "recommendation-refresh");
        thread.setDaemon(true);
        return thread;
    });
    private final Map<String, Long> lastRefreshAt = new ConcurrentHashMap<>();

    public RecommendationPipelineService(
            StringRedisTemplate redisTemplate,
            JdbcTemplate jdbcTemplate,
            RecommendationModelClient modelClient,
            VideoCatalogService videoCatalogService) {
        this.redisTemplate = redisTemplate;
        this.jdbcTemplate = jdbcTemplate;
        this.modelClient = modelClient;
        this.videoCatalogService = videoCatalogService;
    }

    public List<Map<String, Object>> feed(String userId, Supplier<List<Map<String, Object>>> fallbackSupplier) {
        if (userId == null || userId.isBlank()) {
            return fallbackSupplier.get();
        }

        List<Map<String, Object>> cached = List.of();
        for (String keyUserId : userKeyCandidates(userId)) {
            cached = videosFromRankKey(recKey(keyUserId), FINAL_LIMIT);
            if (!cached.isEmpty()) {
                break;
            }
        }
        triggerRefresh(userId);
        return cached.isEmpty() ? fallbackSupplier.get() : cached;
    }

    public void refreshNow(String userId) {
        if (userId == null || userId.isBlank()) {
            return;
        }
        List<String> keyUserIds = userKeyCandidates(userId);
        String modelUserId = modelUserId(keyUserIds);
        List<ScoredVideo> recall = recallCandidates(keyUserIds);
        if (recall.isEmpty()) {
            recall = fallbackCandidates();
        }
        if (recall.isEmpty()) {
            return;
        }

        List<ScoredVideo> coarse = modelClient.coarseRank(modelUserId, recall, COARSE_LIMIT);
        writeRankForUsers(keyUserIds, this::coarseKey, coarse);

        List<ScoredVideo> fine = modelClient.fineRank(modelUserId, coarse, FINE_LIMIT);
        writeRankForUsers(keyUserIds, this::fineKey, fine);

        List<ScoredVideo> diverse = diversify(fine, FINAL_LIMIT);
        writeRankForUsers(keyUserIds, this::recKey, diverse);
    }

    private void triggerRefresh(String userId) {
        long now = System.currentTimeMillis();
        Long previous = lastRefreshAt.put(userId, now);
        if (previous != null && now - previous < MIN_REFRESH_INTERVAL_MS) {
            return;
        }
        refreshExecutor.submit(() -> {
            try {
                refreshNow(userId);
            } catch (RuntimeException ignored) {
                // Recommendation refresh is best effort; the request path still has the normal feed fallback.
            }
        });
    }

    private List<ScoredVideo> recallCandidates(List<String> userIds) {
        Map<String, ScoredVideo> merged = new LinkedHashMap<>();
        for (String userId : userIds) {
            mergeRecallKey(merged, "recall:" + userId, "recall");
            mergeRecallKey(merged, "recall:tag:user:" + userId, "tag");
            mergeRecallKey(merged, "recall:cf:user:" + userId, "cf");
        }

        List<String> ids = merged.keySet().stream().limit(RECALL_LIMIT).toList();
        Set<String> existingIds = new HashSet<>(videoCatalogService.publicVideosByCodes(ids).stream()
                .map(video -> String.valueOf(video.get("id")))
                .toList());

        return merged.values().stream()
                .filter(item -> existingIds.contains(item.videoId()))
                .sorted(Comparator.comparingDouble(ScoredVideo::score).reversed())
                .limit(RECALL_LIMIT)
                .toList();
    }

    private void mergeRecallKey(Map<String, ScoredVideo> merged, String key, String source) {
        Set<ZSetOperations.TypedTuple<String>> tuples = redisTemplate.opsForZSet()
                .reverseRangeWithScores(key, 0, RECALL_LIMIT - 1);
        if (tuples == null || tuples.isEmpty()) {
            return;
        }
        for (ZSetOperations.TypedTuple<String> tuple : tuples) {
            String videoId = tuple.getValue();
            if (videoId == null || videoId.isBlank()) {
                continue;
            }
            double score = tuple.getScore() == null ? 0d : tuple.getScore();
            ScoredVideo previous = merged.get(videoId);
            if (previous == null) {
                merged.put(videoId, new ScoredVideo(videoId, score, source));
            } else {
                merged.put(videoId, new ScoredVideo(videoId, previous.score() + score, previous.source() + "+" + source));
            }
        }
    }

    private List<ScoredVideo> fallbackCandidates() {
        List<Map<String, Object>> videos = videoCatalogService.publicFeed(RECALL_LIMIT);
        List<ScoredVideo> candidates = new ArrayList<>();
        for (int i = 0; i < videos.size(); i++) {
            Object id = videos.get(i).get("id");
            if (id != null) {
                candidates.add(new ScoredVideo(String.valueOf(id), videos.size() - i, "public-feed"));
            }
        }
        return candidates;
    }

    private List<ScoredVideo> diversify(List<ScoredVideo> fine, int limit) {
        if (fine.isEmpty()) {
            return List.of();
        }
        List<String> ids = fine.stream().map(ScoredVideo::videoId).toList();
        Map<String, Map<String, Object>> videoMap = new HashMap<>();
        for (Map<String, Object> video : videoCatalogService.publicVideosByCodes(ids)) {
            Object id = video.get("id");
            if (id != null) {
                videoMap.put(String.valueOf(id), video);
            }
        }

        Map<String, Integer> categoryCount = new HashMap<>();
        Map<String, Integer> authorCount = new HashMap<>();
        List<ScoredVideo> result = new ArrayList<>();
        for (ScoredVideo item : fine) {
            Map<String, Object> video = videoMap.get(item.videoId());
            String category = valueOf(video, "category");
            String authorId = valueOf(video, "authorId");
            if (categoryCount.getOrDefault(category, 0) >= 4 || authorCount.getOrDefault(authorId, 0) >= 3) {
                continue;
            }
            result.add(item);
            categoryCount.merge(category, 1, Integer::sum);
            authorCount.merge(authorId, 1, Integer::sum);
            if (result.size() >= limit) {
                return result;
            }
        }
        for (ScoredVideo item : fine) {
            if (result.contains(item)) {
                continue;
            }
            result.add(item);
            if (result.size() >= limit) {
                break;
            }
        }
        return result;
    }

    private List<Map<String, Object>> videosFromRankKey(String key, int limit) {
        List<String> ids = readRankIds(key, limit);
        return ids.isEmpty() ? List.of() : videoCatalogService.publicVideosByCodes(ids);
    }

    private List<String> readRankIds(String key, int limit) {
        Set<String> ids = redisTemplate.opsForZSet().reverseRange(key, 0, limit - 1);
        return ids == null ? List.of() : new ArrayList<>(ids);
    }

    private void writeRank(String key, List<ScoredVideo> items) {
        redisTemplate.delete(key);
        if (items.isEmpty()) {
            return;
        }
        for (int i = 0; i < items.size(); i++) {
            ScoredVideo item = items.get(i);
            double score = item.score() + (items.size() - i) / 100000d;
            redisTemplate.opsForZSet().add(key, item.videoId(), score);
        }
        redisTemplate.expire(key, RESULT_TTL);
    }

    private void writeRankForUsers(List<String> userIds, Function<String, String> keyFactory, List<ScoredVideo> items) {
        for (String userId : userIds) {
            writeRank(keyFactory.apply(userId), items);
        }
    }

    private List<String> userKeyCandidates(String userId) {
        LinkedHashSet<String> userIds = new LinkedHashSet<>();
        String trimmed = userId == null ? "" : userId.trim();
        if (trimmed.isBlank()) {
            return List.of();
        }
        userIds.add(trimmed);
        if (trimmed.matches("\\d+")) {
            String userCode = resolveUserCode(trimmed);
            if (userCode != null && !userCode.isBlank()) {
                userIds.add(userCode);
            }
        } else {
            String dbId = resolveUserDbId(trimmed);
            if (dbId != null && !dbId.isBlank()) {
                userIds.add(dbId);
            }
        }
        return new ArrayList<>(userIds);
    }

    private String modelUserId(List<String> userIds) {
        for (String userId : userIds) {
            if (userId.matches("\\d+")) {
                return userId;
            }
        }
        return userIds.isEmpty() ? "" : userIds.get(0);
    }

    private String resolveUserDbId(String userCode) {
        try {
            Long id = jdbcTemplate.queryForObject("SELECT id FROM users WHERE user_code = ?", Long.class, userCode);
            return id == null ? null : String.valueOf(id);
        } catch (EmptyResultDataAccessException exception) {
            return null;
        }
    }

    private String resolveUserCode(String userId) {
        try {
            return jdbcTemplate.queryForObject("SELECT user_code FROM users WHERE id = ?", String.class, Long.parseLong(userId));
        } catch (EmptyResultDataAccessException | NumberFormatException exception) {
            return null;
        }
    }

    private String valueOf(Map<String, Object> video, String key) {
        if (video == null) {
            return "";
        }
        Object value = video.get(key);
        return value == null ? "" : String.valueOf(value);
    }

    private String recKey(String userId) {
        return "rec:" + userId;
    }

    private String coarseKey(String userId) {
        return "rank:coarse:" + userId;
    }

    private String fineKey(String userId) {
        return "rank:fine:" + userId;
    }

    @PreDestroy
    public void shutdown() {
        refreshExecutor.shutdownNow();
    }
}
