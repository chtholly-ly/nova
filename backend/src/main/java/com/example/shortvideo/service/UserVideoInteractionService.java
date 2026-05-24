package com.example.shortvideo.service;

import com.example.shortvideo.storage.MinioStorageService;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

@Service
public class UserVideoInteractionService {

    private final JdbcTemplate jdbcTemplate;
    private final MinioStorageService minioStorageService;

    public UserVideoInteractionService(JdbcTemplate jdbcTemplate, MinioStorageService minioStorageService) {
        this.jdbcTemplate = jdbcTemplate;
        this.minioStorageService = minioStorageService;
    }

    public Map<String, Object> toggleLike(String userCode, String videoCode) {
        long userId = requireUserId(userCode);
        long videoId = requireVideoId(videoCode);
        boolean liked = exists("video_likes", userId, videoId);
        if (liked) {
            jdbcTemplate.update("DELETE FROM video_likes WHERE user_id = ? AND video_id = ?", userId, videoId);
            jdbcTemplate.update("UPDATE videos SET likes_count = GREATEST(likes_count - 1, 0), updated_at = CURRENT_TIMESTAMP WHERE id = ?", videoId);
        } else {
            jdbcTemplate.update("INSERT IGNORE INTO video_likes (user_id, video_id) VALUES (?, ?)", userId, videoId);
            jdbcTemplate.update("UPDATE videos SET likes_count = likes_count + 1, updated_at = CURRENT_TIMESTAMP WHERE id = ?", videoId);
        }
        syncAuthorLikes(videoId);
        long likes = jdbcTemplate.queryForObject("SELECT likes_count FROM videos WHERE id = ?", Long.class, videoId);
        return DemoDataService.mapOf("videoId", videoCode, "liked", !liked, "likes", likes);
    }

    public Map<String, Object> toggleCollect(String userCode, String videoCode) {
        long userId = requireUserId(userCode);
        long videoId = requireVideoId(videoCode);
        boolean collected = exists("video_collections", userId, videoId);
        if (collected) {
            jdbcTemplate.update("DELETE FROM video_collections WHERE user_id = ? AND video_id = ?", userId, videoId);
        } else {
            jdbcTemplate.update("INSERT IGNORE INTO video_collections (user_id, video_id) VALUES (?, ?)", userId, videoId);
        }
        return DemoDataService.mapOf("videoId", videoCode, "collected", !collected);
    }

    public Map<String, Object> recordWatchHistory(String userCode, String videoCode) {
        long userId = requireUserId(userCode);
        long videoId = requireVideoId(videoCode);
        jdbcTemplate.update("""
                INSERT INTO video_watch_history (user_id, video_id, watch_count, watched_at)
                VALUES (?, ?, 1, CURRENT_TIMESTAMP)
                ON DUPLICATE KEY UPDATE
                  watch_count = watch_count + 1,
                  watched_at = CURRENT_TIMESTAMP,
                  updated_at = CURRENT_TIMESTAMP
                """, userId, videoId);
        return DemoDataService.mapOf("videoId", videoCode, "recorded", true);
    }

    public Map<String, Object> toggleWatchLater(String userCode, String videoCode) {
        long userId = requireUserId(userCode);
        long videoId = requireVideoId(videoCode);
        boolean saved = exists("video_watch_later", userId, videoId);
        if (saved) {
            jdbcTemplate.update("DELETE FROM video_watch_later WHERE user_id = ? AND video_id = ?", userId, videoId);
        } else {
            jdbcTemplate.update("INSERT IGNORE INTO video_watch_later (user_id, video_id) VALUES (?, ?)", userId, videoId);
        }
        return DemoDataService.mapOf("videoId", videoCode, "watchLater", !saved);
    }

    public void deleteWatchHistory(String userCode, String videoCode) {
        long userId = requireUserId(userCode);
        long videoId = requireVideoId(videoCode);
        jdbcTemplate.update("DELETE FROM video_watch_history WHERE user_id = ? AND video_id = ?", userId, videoId);
    }

    public void clearWatchHistory(String userCode) {
        long userId = requireUserId(userCode);
        jdbcTemplate.update("DELETE FROM video_watch_history WHERE user_id = ?", userId);
    }

    public Map<String, Object> library(String userCode) {
        long userId = requireUserId(userCode);
        return DemoDataService.mapOf(
                "liked", videosFor(userId, "video_likes"),
                "collected", videosFor(userId, "video_collections"),
                "history", historyFor(userId),
                "watchLater", videosFor(userId, "video_watch_later")
        );
    }

    private List<Map<String, Object>> videosFor(long userId, String tableName) {
        return jdbcTemplate.query("""
                SELECT video.video_code, video.title, COALESCE(author.nickname, video.author_user_code, 'nova') AS author,
                       COALESCE(author.avatar_object_name, CONCAT('avatars/', COALESCE(video.author_user_code, 'u10001'), '.jpg')) AS author_avatar,
                       video.category, video.description, video.tags, video.video_object_name, video.cover_object_name,
                       video.views_count, video.likes_count, video.comments_count, video.shares_count,
                       video.video_duration,
                       EXISTS(SELECT 1 FROM video_likes likes WHERE likes.user_id = ? AND likes.video_id = video.id) AS liked,
                       EXISTS(SELECT 1 FROM video_collections collections WHERE collections.user_id = ? AND collections.video_id = video.id) AS collected
                FROM %s interaction
                JOIN videos video ON video.id = interaction.video_id
                LEFT JOIN users author ON author.user_code = video.author_user_code
                WHERE interaction.user_id = ?
                ORDER BY interaction.created_at DESC
                """.formatted(tableName), this::mapVideo, userId, userId, userId);
    }

    private List<Map<String, Object>> historyFor(long userId) {
        return jdbcTemplate.query("""
                SELECT video.video_code, video.title, COALESCE(author.nickname, video.author_user_code, 'nova') AS author,
                       COALESCE(author.avatar_object_name, CONCAT('avatars/', COALESCE(video.author_user_code, 'u10001'), '.jpg')) AS author_avatar,
                       video.category, video.description, video.tags, video.video_object_name, video.cover_object_name,
                       video.views_count, video.likes_count, video.comments_count, video.shares_count,
                       video.video_duration, history.watched_at,
                       EXISTS(SELECT 1 FROM video_likes likes WHERE likes.user_id = ? AND likes.video_id = video.id) AS liked,
                       EXISTS(SELECT 1 FROM video_collections collections WHERE collections.user_id = ? AND collections.video_id = video.id) AS collected
                FROM video_watch_history history
                JOIN videos video ON video.id = history.video_id
                LEFT JOIN users author ON author.user_code = video.author_user_code
                WHERE history.user_id = ?
                ORDER BY history.watched_at DESC
                LIMIT 100
                """, this::mapVideo, userId, userId, userId);
    }

    private Map<String, Object> mapVideo(ResultSet resultSet, int rowNumber) throws SQLException {
        String videoCode = resultSet.getString("video_code");
        String videoObjectName = valueOrDefault(resultSet.getString("video_object_name"), "videos/" + videoCode + ".mp4");
        String coverObjectName = valueOrDefault(resultSet.getString("cover_object_name"), "covers/" + videoCode + ".jpg");
        String authorAvatar = valueOrDefault(resultSet.getString("author_avatar"), "avatars/u10001.jpg");
        return DemoDataService.mapOf(
                "id", videoCode,
                "title", resultSet.getString("title"),
                "author", resultSet.getString("author"),
                "authorAvatar", minioStorageService.mediaUrl(authorAvatar),
                "videoUrl", minioStorageService.mediaUrl(videoObjectName),
                "coverUrl", minioStorageService.mediaUrl(coverObjectName),
                "category", resultSet.getString("category"),
                "tags", List.of(valueOrDefault(resultSet.getString("category"), "短视频")),
                "reason", valueOrDefault(resultSet.getString("description"), "来自你的账号互动记录"),
                "views", resultSet.getLong("views_count"),
                "likes", resultSet.getLong("likes_count"),
                "comments", resultSet.getLong("comments_count"),
                "shares", resultSet.getLong("shares_count"),
                "durationMs", resultSet.getLong("video_duration"),
                "liked", resultSet.getBoolean("liked"),
                "collected", resultSet.getBoolean("collected"),
                "watchedAt", watchedAt(resultSet),
                "live", false
        );
    }

    private String watchedAt(ResultSet resultSet) {
        try {
            var watchedAt = resultSet.getTimestamp("watched_at");
            return watchedAt == null ? "" : watchedAt.toLocalDateTime().toString().replace('T', ' ');
        } catch (SQLException exception) {
            return "";
        }
    }

    private boolean exists(String tableName, long userId, long videoId) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM " + tableName + " WHERE user_id = ? AND video_id = ?",
                Integer.class,
                userId,
                videoId);
        return count != null && count > 0;
    }

    private void syncAuthorLikes(long videoId) {
        String authorUserCode = jdbcTemplate.queryForObject(
                "SELECT author_user_code FROM videos WHERE id = ?",
                String.class,
                videoId);
        if (authorUserCode == null || authorUserCode.isBlank()) {
            return;
        }
        jdbcTemplate.update("""
                UPDATE users
                SET likes_count = (
                    SELECT COALESCE(SUM(likes_count), 0)
                    FROM videos
                    WHERE author_user_code = ?
                ),
                    updated_at = CURRENT_TIMESTAMP
                WHERE user_code = ?
                """, authorUserCode, authorUserCode);
    }

    private long requireUserId(String userCode) {
        try {
            return jdbcTemplate.queryForObject("SELECT id FROM users WHERE user_code = ?", Long.class, userCode);
        } catch (EmptyResultDataAccessException exception) {
            throw new IllegalArgumentException("User not found");
        }
    }

    private long requireVideoId(String videoCode) {
        try {
            return jdbcTemplate.queryForObject("SELECT id FROM videos WHERE video_code = ?", Long.class, videoCode);
        } catch (EmptyResultDataAccessException exception) {
            throw new IllegalArgumentException("Video not found");
        }
    }

    private String valueOrDefault(String value, String fallback) {
        return value == null || value.isBlank() ? fallback : value;
    }
}
