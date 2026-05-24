package com.example.shortvideo.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.List;
import java.util.Map;

@Service
public class VideoRankingCacheService {

    public static final String TOP_VIEWED_TOP_10_PERCENT_KEY = "nova:videos:top-viewed:top10percent";
    private static final double TOP_VIEWED_PERCENT = 0.10D;
    private static final Duration CACHE_TTL = Duration.ofMinutes(30);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final VideoCatalogService videoCatalogService;

    public VideoRankingCacheService(
            StringRedisTemplate redisTemplate,
            ObjectMapper objectMapper,
            VideoCatalogService videoCatalogService
    ) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.videoCatalogService = videoCatalogService;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void warmTopViewedCache() {
        refreshTopViewedTop10Percent();
    }

    public List<Map<String, Object>> topViewedTop10Percent() {
        try {
            String cached = redisTemplate.opsForValue().get(TOP_VIEWED_TOP_10_PERCENT_KEY);
            if (StringUtils.hasText(cached)) {
                return objectMapper.readValue(cached, new TypeReference<List<Map<String, Object>>>() {
                });
            }
        } catch (Exception ignored) {
            // Redis is an acceleration layer. If it is unavailable, MySQL remains the source of truth.
        }
        return refreshTopViewedTop10Percent();
    }

    public List<Map<String, Object>> refreshTopViewedTop10Percent() {
        List<Map<String, Object>> videos = videoCatalogService.topViewedPublicVideoPercent(TOP_VIEWED_PERCENT);
        try {
            redisTemplate.opsForValue().set(
                    TOP_VIEWED_TOP_10_PERCENT_KEY,
                    objectMapper.writeValueAsString(videos),
                    CACHE_TTL
            );
        } catch (Exception ignored) {
            // Keep the application usable even when Redis is down during local demos.
        }
        return videos;
    }
}
