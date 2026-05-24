package com.example.shortvideo.service;

import com.example.shortvideo.realtime.BehaviorEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Service
public class BehaviorLogService {

    private static final ZoneId MODEL_ZONE = ZoneId.of("Asia/Shanghai");
    private static final DateTimeFormatter DATE_FORMAT = DateTimeFormatter.BASIC_ISO_DATE;
    private static final DateTimeFormatter HOUR_MIN_FORMAT = DateTimeFormatter.ofPattern("HHmm");
    private static final DateTimeFormatter HOUR_FORMAT = DateTimeFormatter.ofPattern("HH");

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final VideoCatalogService videoCatalogService;

    public BehaviorLogService(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper, VideoCatalogService videoCatalogService) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
        this.videoCatalogService = videoCatalogService;
    }

    public void recordExposure(String userCode, Map<String, Object> video, String scene) {
        videoCatalogService.upsertFeedVideo(video);
        if (!hasLoggedInUser(userCode)) {
            return;
        }
        Map<String, Object> properties = new HashMap<>();
        properties.put("scene", scene);
        properties.put("source", "feed");
        String videoCode = String.valueOf(video.get("id"));
        insertLog("e-" + UUID.randomUUID(), userCode.trim(), videoCode, "exposure", properties, Instant.now(), scene);
    }

    public void recordEvent(BehaviorEvent event) {
        if (!hasLoggedInUser(event.userId())) {
            return;
        }
        insertLog(
                event.eventId(),
                event.userId().trim(),
                event.videoId(),
                event.eventType(),
                event.properties(),
                event.occurredAt(),
                stringProperty(event.properties(), "scene", null));
    }

    private void insertLog(
            String eventId,
            String userCode,
            String videoCode,
            String behaviorType,
            Map<String, Object> properties,
            Instant occurredAt,
            String scene
    ) {
        Instant eventInstant = occurredAt == null ? Instant.now() : occurredAt;
        LocalDateTime localTime = LocalDateTime.ofInstant(eventInstant, MODEL_ZONE);
        VideoCatalogService.VideoSnapshot video = videoCatalogService.findSnapshot(videoCode);
        UserIdentity user = resolveUserIdentity(userCode);
        if (user == null) {
            return;
        }

        long playTimeMs = longProperty(properties, "playTimeMs", "watchTimeMs", 0);
        long durationMs = longProperty(properties, "durationMs", "duration", durationMs(video));
        long profileStayTime = longProperty(properties, "profileStayTime", "profile_stay_time", 0);
        long commentStayTime = longProperty(properties, "commentStayTime", "comment_stay_time", 0);

        int isClick = isClickBehavior(behaviorType) ? 1 : intProperty(properties, "isClick", 0);
        int isLike = flag(behaviorType, "like");
        int isFollow = flag(behaviorType, "follow");
        int isComment = flag(behaviorType, "comment");
        int isForward = flag(behaviorType, "share");
        int isHate = flag(behaviorType, "hate");
        int collect = flag(behaviorType, "collect");
        int longView = playTimeMs > 0 && durationMs > 0 && playTimeMs >= Math.min(durationMs * 0.8, 30_000) ? 1 : 0;
        int isProfileEnter = flag(behaviorType, "profile_enter");
        int isRand = intProperty(properties, "isRand", 0);

        jdbcTemplate.update("""
                INSERT INTO behavior_logs (
                  event_id, user_id, video_id, author_user_id, behavior_type,
                  event_time, event_date, event_hourmin, event_time_ms, p_date, p_hour, exposed_time,
                  is_click, is_like, is_follow, is_comment, is_forward, is_hate, long_view,
                  play_time_ms, duration_ms, profile_stay_time, comment_stay_time,
                  is_profile_enter, is_rand, tab, watch_time, duration,
                  cvm_like, click, comment, follow, collect, forward, hate,
                  category_id, category_level, parent_id, root_id, tag_name, title,
                  author_fans_count, request_id, scene, source, properties
                ) VALUES (
                  ?, ?, ?, ?, ?,
                  ?, ?, ?, ?, ?, ?, ?,
                  ?, ?, ?, ?, ?, ?, ?,
                  ?, ?, ?, ?,
                  ?, ?, ?, ?, ?,
                  ?, ?, ?, ?, ?, ?, ?,
                  ?, ?, ?, ?, ?, ?,
                  ?, ?, ?, ?, ?
                )
                """,
                eventId,
                user.userId(),
                video.id(),
                video.authorUserId(),
                behaviorType,
                java.sql.Timestamp.from(eventInstant),
                localTime.format(DATE_FORMAT),
                localTime.format(HOUR_MIN_FORMAT),
                eventInstant.toEpochMilli(),
                localTime.format(DATE_FORMAT),
                localTime.format(HOUR_FORMAT),
                eventInstant.getEpochSecond(),
                isClick,
                isLike,
                isFollow,
                isComment,
                isForward,
                isHate,
                longView,
                playTimeMs,
                durationMs,
                profileStayTime,
                commentStayTime,
                isProfileEnter,
                isRand,
                stringProperty(properties, "tab", "1"),
                millisToSeconds(playTimeMs),
                millisToSeconds(durationMs),
                isLike,
                isClick,
                isComment,
                isFollow,
                collect,
                isForward,
                isHate,
                firstText(video.categoryId(), video.category()),
                video.categoryLevel(),
                video.parentId(),
                video.rootId(),
                firstText(video.tagName(), video.category()),
                video.title(),
                longProperty(properties, "authorFansCount", "author_fans_count", 0),
                stringProperty(properties, "requestId", null),
                scene,
                stringProperty(properties, "source", behaviorType),
                toJson(properties));
    }

    private boolean hasLoggedInUser(String userCode) {
        return userCode != null && !userCode.isBlank();
    }

    private UserIdentity resolveUserIdentity(String userCodeOrId) {
        String identifier = userCodeOrId == null ? "" : userCodeOrId.trim();
        if (identifier.isBlank()) {
            return null;
        }
        if (identifier.matches("\\d+")) {
            try {
                return queryUserIdentity("SELECT id, user_code FROM users WHERE id = ?", Long.parseLong(identifier));
            } catch (EmptyResultDataAccessException ignored) {
                // Fall back to user_code lookup below.
            }
        }
        try {
            return queryUserIdentity("SELECT id, user_code FROM users WHERE user_code = ?", identifier);
        } catch (EmptyResultDataAccessException exception) {
            return null;
        }
    }

    private UserIdentity queryUserIdentity(String sql, Object parameter) {
        return jdbcTemplate.queryForObject(sql, (resultSet, rowNumber) -> new UserIdentity(
                resultSet.getLong("id"),
                resultSet.getString("user_code")), parameter);
    }

    private boolean isClickBehavior(String behaviorType) {
        return switch (behaviorType) {
            case "play", "like", "collect", "share", "comment", "follow", "hate", "profile_enter" -> true;
            default -> false;
        };
    }

    private int flag(String behaviorType, String target) {
        return target.equals(behaviorType) ? 1 : 0;
    }

    private long durationMs(VideoCatalogService.VideoSnapshot video) {
        BigDecimal duration = video.videoDuration();
        if (duration == null) {
            return 0;
        }
        return duration.longValue();
    }

    private BigDecimal millisToSeconds(long millis) {
        return BigDecimal.valueOf(millis).divide(BigDecimal.valueOf(1000), 3, RoundingMode.HALF_UP);
    }

    private String firstText(String primary, String fallback) {
        return primary != null && !primary.isBlank() ? primary : fallback;
    }

    private String stringProperty(Map<String, Object> properties, String key, String fallback) {
        if (properties == null || properties.get(key) == null) {
            return fallback;
        }
        return String.valueOf(properties.get(key));
    }

    private long longProperty(Map<String, Object> properties, String key, String alias, long fallback) {
        Object value = properties == null ? null : properties.get(key);
        if (value == null && alias != null && properties != null) {
            value = properties.get(alias);
        }
        if (value instanceof Number number) {
            return number.longValue();
        }
        try {
            return value == null ? fallback : Long.parseLong(String.valueOf(value));
        } catch (Exception exception) {
            return fallback;
        }
    }

    private int intProperty(Map<String, Object> properties, String key, int fallback) {
        return (int) longProperty(properties, key, null, fallback);
    }

    private String toJson(Map<String, Object> value) {
        try {
            return objectMapper.writeValueAsString(value == null ? Map.of() : value);
        } catch (JsonProcessingException exception) {
            return "{}";
        }
    }

    private record UserIdentity(long userId, String userCode) {
    }
}
