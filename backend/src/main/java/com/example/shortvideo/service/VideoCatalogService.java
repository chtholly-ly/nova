package com.example.shortvideo.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.example.shortvideo.storage.MinioStorageService;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

@Service
public class VideoCatalogService {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final MinioStorageService minioStorageService;

    public VideoCatalogService(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper, MinioStorageService minioStorageService) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
        this.minioStorageService = minioStorageService;
    }

    public synchronized String nextVideoCode() {
        Long maxNumber = jdbcTemplate.queryForObject("""
                SELECT COALESCE(MAX(CAST(SUBSTRING(video_code, 2) AS UNSIGNED)), 0)
                FROM videos
                WHERE video_code REGEXP '^v[0-9]+$'
                """, Long.class);
        Integer maxWidth = jdbcTemplate.queryForObject("""
                SELECT COALESCE(MAX(CHAR_LENGTH(video_code) - 1), 4)
                FROM videos
                WHERE video_code REGEXP '^v[0-9]+$'
                """, Integer.class);
        long nextNumber = (maxNumber == null ? 0 : maxNumber) + 1;
        int width = Math.max(Math.max(maxWidth == null ? 4 : maxWidth, 4), String.valueOf(nextNumber).length());
        return "v" + String.format("%0" + width + "d", nextNumber);
    }

    public List<String> saveUploadedVideo(String videoCode, String authorUserCode, String title, String description, String category, String rawTags, String videoType, String objectName, boolean privateVideo) {
        String safeCategory = safeCategory(category);
        String safeVideoType = safeVideoType(videoType, safeCategory);
        List<String> safeTags = safeTags(rawTags, safeCategory);
        String visibleStatus = privateVideo ? "1" : "0";
        String categoryId = categoryIdOf(safeCategory);
        jdbcTemplate.update("""
                INSERT INTO videos (
                  video_code, author_user_code, title, description, category, tags,
                  video_object_name, status, video_type, upload_dt, upload_type,
                  visible_status, category_id, category_level, parent_id, root_id, tag_name, tag, storage_provider
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 'PUBLISHED', ?, ?, 'UserUpload', ?, ?, 1, ?, ?, ?, ?, 'minio')
                ON DUPLICATE KEY UPDATE
                  author_user_code = VALUES(author_user_code),
                  title = VALUES(title),
                  category = VALUES(category),
                  tags = VALUES(tags),
                  video_object_name = VALUES(video_object_name),
                  video_type = VALUES(video_type),
                  visible_status = VALUES(visible_status),
                  status = VALUES(status),
                  storage_provider = VALUES(storage_provider),
                  updated_at = CURRENT_TIMESTAMP
                """,
                videoCode,
                authorUserCode,
                safeTitle(title),
                safeDescription(description),
                safeCategory,
                toJson(safeTags),
                objectName,
                safeVideoType,
                LocalDate.now(),
                visibleStatus,
                categoryId,
                categoryId,
                categoryId,
                tagNameOf(safeCategory),
                String.join(",", safeTags));
        return safeTags;
    }

    public List<Map<String, Object>> publicFeed(int limit) {
        return jdbcTemplate.query("""
                SELECT video.video_code, video.title,
                       video.author_user_code AS author_user_code,
                       COALESCE(author.nickname, video.author_user_code, 'nova') AS author,
                       COALESCE(author.avatar_object_name, CONCAT('avatars/', COALESCE(video.author_user_code, 'u10001'), '.jpg')) AS author_avatar,
                       video.category, video.description, video.tags, video.video_object_name, video.cover_object_name,
                       video.upload_type,
                       video.views_count, video.likes_count, video.comments_count, video.shares_count,
                       video.video_duration, video.visible_status
                FROM videos video
                LEFT JOIN users author ON author.user_code = video.author_user_code
                WHERE video.status = 'PUBLISHED'
                  AND COALESCE(video.visible_status, '0') = '0'
                ORDER BY video.created_at DESC, video.id DESC
                LIMIT ?
                """, this::mapVideo, Math.max(1, limit));
    }

    public List<Map<String, Object>> publicVideosByCodes(List<String> videoCodes) {
        if (videoCodes == null || videoCodes.isEmpty()) {
            return List.of();
        }
        List<String> uniqueCodes = new ArrayList<>(new LinkedHashSet<>(videoCodes));
        String placeholders = String.join(",", Collections.nCopies(uniqueCodes.size(), "?"));
        List<Map<String, Object>> rows = jdbcTemplate.query("""
                SELECT video.video_code, video.title,
                       video.author_user_code AS author_user_code,
                       COALESCE(author.nickname, video.author_user_code, 'nova') AS author,
                       COALESCE(author.avatar_object_name, CONCAT('avatars/', COALESCE(video.author_user_code, 'u10001'), '.jpg')) AS author_avatar,
                       video.category, video.description, video.tags, video.video_object_name, video.cover_object_name,
                       video.upload_type,
                       video.views_count, video.likes_count, video.comments_count, video.shares_count,
                       video.video_duration, video.visible_status
                FROM videos video
                LEFT JOIN users author ON author.user_code = video.author_user_code
                WHERE video.status = 'PUBLISHED'
                  AND COALESCE(video.visible_status, '0') = '0'
                  AND video.video_code IN (%s)
                """.formatted(placeholders), this::mapVideo, uniqueCodes.toArray());

        Map<String, Map<String, Object>> byCode = new HashMap<>();
        for (Map<String, Object> row : rows) {
            Object id = row.get("id");
            if (id != null) {
                byCode.put(String.valueOf(id), row);
            }
        }
        List<Map<String, Object>> ordered = new ArrayList<>();
        for (String videoCode : uniqueCodes) {
            Map<String, Object> row = byCode.get(videoCode);
            if (row != null) {
                ordered.add(row);
            }
        }
        return ordered;
    }

    public int publicVideoCount() {
        Integer count = jdbcTemplate.queryForObject("""
                SELECT COUNT(*)
                FROM videos video
                WHERE video.status = 'PUBLISHED'
                  AND COALESCE(video.visible_status, '0') = '0'
                """, Integer.class);
        return count == null ? 0 : count;
    }

    public List<Map<String, Object>> topViewedPublicVideos(int limit) {
        return jdbcTemplate.query("""
                SELECT video.video_code, video.title,
                       video.author_user_code AS author_user_code,
                       COALESCE(author.nickname, video.author_user_code, 'nova') AS author,
                       COALESCE(author.avatar_object_name, CONCAT('avatars/', COALESCE(video.author_user_code, 'u10001'), '.jpg')) AS author_avatar,
                       video.category, video.description, video.tags, video.video_object_name, video.cover_object_name,
                       video.upload_type,
                       video.views_count, video.likes_count, video.comments_count, video.shares_count,
                       video.video_duration, video.visible_status
                FROM videos video
                LEFT JOIN users author ON author.user_code = video.author_user_code
                WHERE video.status = 'PUBLISHED'
                  AND COALESCE(video.visible_status, '0') = '0'
                ORDER BY video.views_count DESC, video.id DESC
                LIMIT ?
                """, this::mapVideo, Math.max(1, limit));
    }

    public List<Map<String, Object>> topViewedPublicVideoPercent(double percent) {
        int total = publicVideoCount();
        if (total <= 0) {
            return List.of();
        }
        int limit = Math.max(1, (int) Math.ceil(total * percent));
        return topViewedPublicVideos(limit);
    }

    public List<Map<String, Object>> worksForUser(String userCode) {
        return jdbcTemplate.query("""
                SELECT video.video_code, video.title,
                       video.author_user_code AS author_user_code,
                       COALESCE(author.nickname, video.author_user_code, 'nova') AS author,
                       COALESCE(author.avatar_object_name, CONCAT('avatars/', COALESCE(video.author_user_code, 'u10001'), '.jpg')) AS author_avatar,
                       video.category, video.description, video.tags, video.video_object_name, video.cover_object_name,
                       video.upload_type,
                       video.views_count, video.likes_count, video.comments_count, video.shares_count,
                       video.video_duration, video.visible_status
                FROM videos video
                LEFT JOIN users author ON author.user_code = video.author_user_code
                WHERE video.author_user_code = ?
                  AND video.status = 'PUBLISHED'
                ORDER BY video.created_at DESC, video.id DESC
                """, this::mapVideo, userCode);
    }

    public List<Map<String, Object>> followingFeed(String userCode, int limit) {
        return jdbcTemplate.query("""
                SELECT video.video_code, video.title,
                       video.author_user_code AS author_user_code,
                       COALESCE(author.nickname, video.author_user_code, 'nova') AS author,
                       COALESCE(author.avatar_object_name, CONCAT('avatars/', COALESCE(video.author_user_code, 'u10001'), '.jpg')) AS author_avatar,
                       video.category, video.description, video.tags, video.video_object_name, video.cover_object_name,
                       video.upload_type,
                       video.views_count, video.likes_count, video.comments_count, video.shares_count,
                       video.video_duration, video.visible_status
                FROM `follow` relation
                JOIN users follower ON follower.id = relation.follower_id
                JOIN users author ON author.id = relation.followed_id
                JOIN videos video ON video.author_user_code = author.user_code
                WHERE follower.user_code = ?
                  AND video.status = 'PUBLISHED'
                  AND COALESCE(video.visible_status, '0') = '0'
                ORDER BY video.created_at DESC, video.id DESC
                LIMIT ?
                """, this::mapVideo, userCode, Math.max(1, limit));
    }

    public void updateVisibility(String videoCode, String userCode, boolean privateVideo) {
        jdbcTemplate.update("""
                UPDATE videos
                SET visible_status = ?, updated_at = CURRENT_TIMESTAMP
                WHERE video_code = ? AND author_user_code = ?
                """, privateVideo ? "1" : "0", videoCode, userCode);
    }

    public Map<String, Object> incrementViews(String videoCode) {
        int updated = jdbcTemplate.update("""
                UPDATE videos
                SET views_count = views_count + 1,
                    updated_at = CURRENT_TIMESTAMP
                WHERE video_code = ?
                """, videoCode);
        long views = updated > 0
                ? jdbcTemplate.queryForObject("SELECT views_count FROM videos WHERE video_code = ?", Long.class, videoCode)
                : 0L;
        return DemoDataService.mapOf("videoId", videoCode, "views", views);
    }

    public Map<String, Object> incrementShares(String videoCode) {
        int updated = jdbcTemplate.update("""
                UPDATE videos
                SET shares_count = shares_count + 1,
                    updated_at = CURRENT_TIMESTAMP
                WHERE video_code = ?
                """, videoCode);
        long shares = updated > 0
                ? jdbcTemplate.queryForObject("SELECT shares_count FROM videos WHERE video_code = ?", Long.class, videoCode)
                : 0L;
        return DemoDataService.mapOf(
                "videoId", videoCode,
                "shares", shares,
                "shareUrl", "/share/" + videoCode
        );
    }

    private Map<String, Object> mapVideo(ResultSet resultSet, int rowNumber) throws SQLException {
        String videoCode = resultSet.getString("video_code");
        String videoObjectName = valueOrDefault(resultSet.getString("video_object_name"), "videos/" + videoCode + ".mp4");
        String coverObjectName = resultSet.getString("cover_object_name");
        boolean userUpload = "UserUpload".equalsIgnoreCase(resultSet.getString("upload_type"))
                || videoObjectName.startsWith("videos/uploads/");
        String avatarObjectName = resultSet.getString("author_avatar");
        return Map.ofEntries(
                Map.entry("id", videoCode),
                Map.entry("title", valueOrDefault(resultSet.getString("title"), "Untitled video")),
                Map.entry("authorId", valueOrDefault(resultSet.getString("author_user_code"), "u10001")),
                Map.entry("author", valueOrDefault(resultSet.getString("author"), "nova")),
                Map.entry("authorAvatar", minioStorageService.mediaUrl(avatarObjectName)),
                Map.entry("videoUrl", minioStorageService.mediaUrl(videoObjectName)),
                Map.entry("coverUrl", StringUtils.hasText(coverObjectName) && !userUpload ? minioStorageService.mediaUrl(coverObjectName) : ""),
                Map.entry("category", valueOrDefault(resultSet.getString("category"), "life")),
                Map.entry("tags", parseTags(resultSet.getString("tags"), resultSet.getString("category"))),
                Map.entry("reason", valueOrDefault(resultSet.getString("description"), "Published from nova.")),
                Map.entry("views", resultSet.getLong("views_count")),
                Map.entry("likes", resultSet.getLong("likes_count")),
                Map.entry("comments", resultSet.getLong("comments_count")),
                Map.entry("shares", resultSet.getLong("shares_count")),
                Map.entry("duration", formatDuration(resultSet.getBigDecimal("video_duration"))),
                Map.entry("visibility", "1".equals(resultSet.getString("visible_status")) ? "private" : "public"),
                Map.entry("collected", false),
                Map.entry("live", false)
        );
    }

    public void upsertLocalMediaVideo(
            String videoCode,
            String title,
            String category,
            String videoObjectName,
            String coverObjectName,
            long durationMs,
            int width,
            int height
    ) {
        String safeCategory = safeCategory(category);
        String categoryId = categoryIdOf(safeCategory);
        jdbcTemplate.update("""
                INSERT INTO videos (
                  video_code, author_user_code, title, description, category, tags,
                  video_object_name, cover_object_name, status, video_type, upload_dt, upload_type,
                  visible_status, video_duration, server_width, server_height, category_id,
                  category_level, parent_id, root_id, tag_name, tag, storage_provider
                ) VALUES (
                  ?, 'u10001', ?, ?, ?, JSON_ARRAY(?, 'short-video', 'local-media'),
                  ?, ?, 'PUBLISHED', 'NORMAL', CURRENT_DATE, 'LocalSeed',
                  '0', ?, ?, ?, ?, 1, ?, ?, ?, ?, 'minio'
                )
                ON DUPLICATE KEY UPDATE
                  title = VALUES(title),
                  description = VALUES(description),
                  category = VALUES(category),
                  tags = VALUES(tags),
                  video_object_name = VALUES(video_object_name),
                  cover_object_name = VALUES(cover_object_name),
                  status = VALUES(status),
                  video_type = VALUES(video_type),
                  upload_dt = VALUES(upload_dt),
                  upload_type = VALUES(upload_type),
                  visible_status = VALUES(visible_status),
                  video_duration = VALUES(video_duration),
                  server_width = VALUES(server_width),
                  server_height = VALUES(server_height),
                  category_id = VALUES(category_id),
                  category_level = VALUES(category_level),
                  parent_id = VALUES(parent_id),
                  root_id = VALUES(root_id),
                  tag_name = VALUES(tag_name),
                  tag = VALUES(tag),
                  storage_provider = VALUES(storage_provider),
                  updated_at = CURRENT_TIMESTAMP
                """,
                videoCode,
                safeTitle(title),
                "Local video synchronized to MinIO.",
                safeCategory,
                safeCategory,
                videoObjectName,
                coverObjectName,
                durationMs,
                width,
                height,
                categoryId,
                categoryId,
                categoryId,
                tagNameOf(safeCategory),
                safeCategory);
    }

    public void upsertFeedVideo(Map<String, Object> video) {
        String videoCode = stringValue(video.get("id"));
        if (!StringUtils.hasText(videoCode)) {
            return;
        }
        String category = safeCategory(stringValue(video.get("category")));
        String categoryId = categoryIdOf(category);
        Long durationMs = optionalNumberValue(video.get("durationMs"));
        jdbcTemplate.update("""
                INSERT INTO videos (
                  video_code, author_user_code, title, description, category, tags,
                  video_object_name, cover_object_name, status, video_type, upload_dt,
                  upload_type, visible_status, video_duration, category_id, category_level,
                  parent_id, root_id, tag_name, tag, views_count, likes_count, comments_count, shares_count
                ) VALUES (?, 'u10001', ?, ?, ?, ?, ?, ?, 'PUBLISHED', 'NORMAL', CURRENT_DATE,
                  'FeedSnapshot', '0', ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?)
                ON DUPLICATE KEY UPDATE
                  title = VALUES(title),
                  description = VALUES(description),
                  category = VALUES(category),
                  tags = VALUES(tags),
                  video_object_name = COALESCE(video_object_name, VALUES(video_object_name)),
                  cover_object_name = COALESCE(cover_object_name, VALUES(cover_object_name)),
                  video_type = VALUES(video_type),
                  upload_dt = VALUES(upload_dt),
                  upload_type = VALUES(upload_type),
                  visible_status = VALUES(visible_status),
                  video_duration = COALESCE(VALUES(video_duration), video_duration),
                  category_id = VALUES(category_id),
                  category_level = VALUES(category_level),
                  parent_id = VALUES(parent_id),
                  root_id = VALUES(root_id),
                  tag_name = VALUES(tag_name),
                  tag = VALUES(tag),
                  views_count = VALUES(views_count),
                  likes_count = VALUES(likes_count),
                  comments_count = VALUES(comments_count),
                  shares_count = VALUES(shares_count),
                  updated_at = CURRENT_TIMESTAMP
                """,
                videoCode,
                safeTitle(stringValue(video.get("title"))),
                stringValue(video.get("reason")),
                category,
                toJson(video.get("tags")),
                "videos/" + videoCode + ".mp4",
                "covers/" + videoCode + ".jpg",
                durationMs,
                categoryId,
                categoryId,
                categoryId,
                tagNameOf(category),
                category,
                numberValue(video.get("views"), 0),
                numberValue(video.get("likes"), 0),
                numberValue(video.get("comments"), 0),
                numberValue(video.get("shares"), 0));
    }

    public VideoSnapshot findSnapshot(String videoCode) {
        try {
            return jdbcTemplate.queryForObject("""
                    SELECT video.id, video.video_code, author.id AS author_user_id,
                           video.author_user_code, video.title, video.category, video.category_id,
                           video.category_level, video.parent_id, video.root_id, video.tag_name,
                           video.video_duration, video.likes_count, video.comments_count, video.shares_count
                    FROM videos video
                    LEFT JOIN users author ON author.user_code = video.author_user_code
                    WHERE video.video_code = ?
                    """, this::mapSnapshot, videoCode);
        } catch (EmptyResultDataAccessException exception) {
            return new VideoSnapshot(0, videoCode, null, null, null, null, null, null, null, null, null, null, 0, 0, 0);
        }
    }

    private VideoSnapshot mapSnapshot(ResultSet resultSet, int rowNumber) throws SQLException {
        return new VideoSnapshot(
                resultSet.getLong("id"),
                resultSet.getString("video_code"),
                (Long) resultSet.getObject("author_user_id"),
                resultSet.getString("author_user_code"),
                resultSet.getString("title"),
                resultSet.getString("category"),
                resultSet.getString("category_id"),
                (Integer) resultSet.getObject("category_level"),
                resultSet.getString("parent_id"),
                resultSet.getString("root_id"),
                resultSet.getString("tag_name"),
                resultSet.getBigDecimal("video_duration"),
                resultSet.getLong("likes_count"),
                resultSet.getLong("comments_count"),
                resultSet.getLong("shares_count")
        );
    }

    private String safeTitle(String value) {
        return StringUtils.hasText(value) ? value.trim() : "Untitled video";
    }

    private String safeDescription(String value) {
        return StringUtils.hasText(value) ? value.trim() : "";
    }

    private String safeCategory(String value) {
        return StringUtils.hasText(value) ? value.trim() : "life";
    }

    private String safeVideoType(String value, String fallback) {
        String safe = StringUtils.hasText(value) ? value.trim() : fallback;
        return safe.length() > 40 ? safe.substring(0, 40) : safe;
    }

    private List<String> safeTags(String rawTags, String category) {
        LinkedHashSet<String> tags = new LinkedHashSet<>();
        if (StringUtils.hasText(category)) {
            tags.add(category.trim());
        }
        if (StringUtils.hasText(rawTags)) {
            for (String tag : rawTags.split("[#,\\s，、]+")) {
                String safeTag = tag.trim();
                if (StringUtils.hasText(safeTag)) {
                    tags.add(safeTag.length() > 40 ? safeTag.substring(0, 40) : safeTag);
                }
                if (tags.size() >= 8) {
                    break;
                }
            }
        }
        if (tags.isEmpty()) {
            tags.add("uploaded");
        }
        return new ArrayList<>(tags);
    }

    private List<String> parseTags(String rawJson, String category) {
        try {
            List<String> tags = objectMapper.readValue(rawJson == null ? "[]" : rawJson, new TypeReference<>() {
            });
            if (!tags.isEmpty()) {
                return tags;
            }
        } catch (Exception ignored) {
            // Fall back to the category below when older rows contain malformed tag data.
        }
        return safeTags("", safeCategory(category));
    }

    private String formatDuration(BigDecimal duration) {
        if (duration == null || duration.longValue() <= 0) {
            return "刚刚";
        }
        long totalSeconds = Math.max(1, Math.round(duration.doubleValue() / 1000.0));
        long minutes = totalSeconds / 60;
        long seconds = totalSeconds % 60;
        return "%02d:%02d".formatted(minutes, seconds);
    }

    private String valueOrDefault(String value, String fallback) {
        return StringUtils.hasText(value) ? value : fallback;
    }

    private String categoryIdOf(String category) {
        return switch (category.toLowerCase()) {
            case "sports", "运动", "体育" -> "36";
            case "tech", "科技", "知识" -> "577";
            case "music", "音乐" -> "36";
            case "life", "生活", "生活vlog" -> "577";
            case "travel", "旅行" -> "36";
            default -> category;
        };
    }

    private String tagNameOf(String category) {
        return switch (category.toLowerCase()) {
            case "sports", "运动", "体育" -> "Positive energy";
            case "tech", "科技", "知识" -> "Knowledge";
            case "music", "音乐" -> "Music";
            case "life", "生活", "生活vlog" -> "Lifestyle";
            case "travel", "旅行" -> "Travel";
            default -> category;
        };
    }

    private String stringValue(Object value) {
        return value == null ? "" : String.valueOf(value);
    }

    private long numberValue(Object value, long fallback) {
        if (value instanceof Number number) {
            return number.longValue();
        }
        try {
            return Long.parseLong(String.valueOf(value));
        } catch (Exception exception) {
            return fallback;
        }
    }

    private Long optionalNumberValue(Object value) {
        if (value instanceof Number number) {
            long longValue = number.longValue();
            return longValue > 0 ? longValue : null;
        }
        try {
            long parsed = Long.parseLong(String.valueOf(value));
            return parsed > 0 ? parsed : null;
        } catch (Exception exception) {
            return null;
        }
    }

    private String toJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value == null ? List.of() : value);
        } catch (JsonProcessingException exception) {
            return "[]";
        }
    }

    public record VideoSnapshot(
            long id,
            String videoCode,
            Long authorUserId,
            String authorUserCode,
            String title,
            String category,
            String categoryId,
            Integer categoryLevel,
            String parentId,
            String rootId,
            String tagName,
            BigDecimal videoDuration,
            long likesCount,
            long commentsCount,
            long sharesCount
    ) {
    }
}
