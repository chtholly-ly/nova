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
import java.util.LinkedHashMap;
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
    private final BehaviorLogKafkaPublisher behaviorLogKafkaPublisher;
    private final MmoeSimulationSampleService mmoeSimulationSampleService;
    private final MmoeRealtimePredictRequestPublisher mmoeRealtimePredictRequestPublisher;

    public BehaviorLogService(
            JdbcTemplate jdbcTemplate,
            ObjectMapper objectMapper,
            VideoCatalogService videoCatalogService,
            BehaviorLogKafkaPublisher behaviorLogKafkaPublisher,
            MmoeSimulationSampleService mmoeSimulationSampleService,
            MmoeRealtimePredictRequestPublisher mmoeRealtimePredictRequestPublisher) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
        this.videoCatalogService = videoCatalogService;
        this.behaviorLogKafkaPublisher = behaviorLogKafkaPublisher;
        this.mmoeSimulationSampleService = mmoeSimulationSampleService;
        this.mmoeRealtimePredictRequestPublisher = mmoeRealtimePredictRequestPublisher;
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
        String eventDate = localTime.format(DATE_FORMAT);
        String eventHourmin = localTime.format(HOUR_MIN_FORMAT);
        String eventHour = localTime.format(HOUR_FORMAT);
        long eventTimeMs = eventInstant.toEpochMilli();
        long exposedTime = eventInstant.getEpochSecond();
        String tab = stringProperty(properties, "tab", "1");
        BigDecimal watchTime = millisToSeconds(playTimeMs);
        BigDecimal duration = millisToSeconds(durationMs);
        String categoryId = firstText(video.categoryId(), video.category());
        String tagName = firstText(video.tagName(), video.category());
        long authorFansCount = longProperty(properties, "authorFansCount", "author_fans_count", 0);
        String requestId = stringProperty(properties, "requestId", null);
        String source = stringProperty(properties, "source", behaviorType);
        String propertiesJson = toJson(properties);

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
                eventDate,
                eventHourmin,
                eventTimeMs,
                eventDate,
                eventHour,
                exposedTime,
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
                tab,
                watchTime,
                duration,
                isLike,
                isClick,
                isComment,
                isFollow,
                collect,
                isForward,
                isHate,
                categoryId,
                video.categoryLevel(),
                video.parentId(),
                video.rootId(),
                tagName,
                video.title(),
                authorFansCount,
                requestId,
                scene,
                source,
                propertiesJson);
        publishKafkaLog(
                eventId,
                findLogId(eventId),
                user,
                video,
                behaviorType,
                eventInstant,
                eventDate,
                eventHourmin,
                eventHour,
                eventTimeMs,
                exposedTime,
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
                tab,
                watchTime,
                duration,
                collect,
                categoryId,
                tagName,
                authorFansCount,
                requestId,
                scene,
                source,
                properties);
        mmoeSimulationSampleService.appendOneSample();
        mmoeRealtimePredictRequestPublisher.publish(eventId, userCode, videoCode, behaviorType);
    }

    private void publishKafkaLog(
            String eventId,
            Long logId,
            UserIdentity user,
            VideoCatalogService.VideoSnapshot video,
            String behaviorType,
            Instant eventInstant,
            String eventDate,
            String eventHourmin,
            String eventHour,
            long eventTimeMs,
            long exposedTime,
            int isClick,
            int isLike,
            int isFollow,
            int isComment,
            int isForward,
            int isHate,
            int longView,
            long playTimeMs,
            long durationMs,
            long profileStayTime,
            long commentStayTime,
            int isProfileEnter,
            int isRand,
            String tab,
            BigDecimal watchTime,
            BigDecimal duration,
            int collect,
            String categoryId,
            String tagName,
            long authorFansCount,
            String requestId,
            String scene,
            String source,
            Map<String, Object> properties) {
        Map<String, Object> after = new LinkedHashMap<>();
        after.put("id", logId);
        after.put("event_id", eventId);
        after.put("user_id", user.userId());
        after.put("user_code", user.userCode());
        after.put("video_id", video.id());
        after.put("video_code", video.videoCode());
        after.put("author_user_id", video.authorUserId());
        after.put("author_user_code", video.authorUserCode());
        after.put("behavior_type", behaviorType);
        after.put("event_time", eventInstant.toString());
        after.put("event_date", eventDate);
        after.put("event_hourmin", eventHourmin);
        after.put("event_time_ms", eventTimeMs);
        after.put("p_date", eventDate);
        after.put("p_hour", eventHour);
        after.put("exposed_time", exposedTime);
        after.put("is_click", isClick);
        after.put("is_like", isLike);
        after.put("is_follow", isFollow);
        after.put("is_comment", isComment);
        after.put("is_forward", isForward);
        after.put("is_hate", isHate);
        after.put("long_view", longView);
        after.put("play_time_ms", playTimeMs);
        after.put("duration_ms", durationMs);
        after.put("profile_stay_time", profileStayTime);
        after.put("comment_stay_time", commentStayTime);
        after.put("is_profile_enter", isProfileEnter);
        after.put("is_rand", isRand);
        after.put("tab", tab);
        after.put("watch_time", watchTime);
        after.put("duration", duration);
        after.put("cvm_like", isLike);
        after.put("click", isClick);
        after.put("comment", isComment);
        after.put("follow", isFollow);
        after.put("collect", collect);
        after.put("forward", isForward);
        after.put("hate", isHate);
        after.put("category_id", categoryId);
        after.put("category_level", video.categoryLevel());
        after.put("parent_id", video.parentId());
        after.put("root_id", video.rootId());
        after.put("tag_name", tagName);
        after.put("title", video.title());
        after.put("author_fans_count", authorFansCount);
        after.put("request_id", requestId);
        after.put("scene", scene);
        after.put("source", source);
        after.put("properties", properties == null ? Map.of() : properties);

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("op", "c");
        payload.put("source", "backend");
        payload.put("table", "behavior_logs");
        payload.put("ts_ms", System.currentTimeMillis());
        payload.put("after", after);
        behaviorLogKafkaPublisher.publish(eventId, payload);
    }

    private Long findLogId(String eventId) {
        try {
            return jdbcTemplate.queryForObject("SELECT id FROM behavior_logs WHERE event_id = ?", Long.class, eventId);
        } catch (EmptyResultDataAccessException exception) {
            return null;
        }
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
