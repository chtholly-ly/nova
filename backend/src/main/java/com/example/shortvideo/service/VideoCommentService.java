package com.example.shortvideo.service;

import com.example.shortvideo.storage.MinioStorageService;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
public class VideoCommentService {

    private final JdbcTemplate jdbcTemplate;
    private final MinioStorageService minioStorageService;

    public VideoCommentService(JdbcTemplate jdbcTemplate, MinioStorageService minioStorageService) {
        this.jdbcTemplate = jdbcTemplate;
        this.minioStorageService = minioStorageService;
    }

    public List<Map<String, Object>> comments(String videoCode, String viewerUserCode) {
        long videoId = requireVideoId(videoCode);
        Long viewerId = optionalUserId(viewerUserCode);
        return jdbcTemplate.query("""
                SELECT comment.comment_code, comment.content, comment.likes_count, comment.created_at,
                       user.user_code, user.nickname, user.avatar_object_name,
                       CASE WHEN comment_like.id IS NULL THEN 0 ELSE 1 END AS liked
                FROM video_comments comment
                JOIN users user ON user.id = comment.user_id
                LEFT JOIN video_comment_likes comment_like
                  ON comment_like.comment_id = comment.id AND comment_like.user_id = ?
                WHERE comment.video_id = ?
                ORDER BY comment.created_at DESC
                """, this::mapComment, viewerId == null ? -1L : viewerId, videoId);
    }

    public Map<String, Object> addComment(String userCode, String videoCode, String content) {
        if (!StringUtils.hasText(content)) {
            throw new IllegalArgumentException("Comment content is required");
        }
        long userId = requireUserId(userCode);
        long videoId = requireVideoId(videoCode);
        String commentCode = "c-" + UUID.randomUUID();
        String safeContent = content.trim();
        jdbcTemplate.update("""
                INSERT INTO video_comments (comment_code, user_id, video_id, content)
                VALUES (?, ?, ?, ?)
                """, commentCode, userId, videoId, safeContent);
        jdbcTemplate.update("UPDATE videos SET comments_count = comments_count + 1, updated_at = CURRENT_TIMESTAMP WHERE id = ?", videoId);
        return DemoDataService.mapOf(
                "id", commentCode,
                "videoId", videoCode,
                "userId", userCode,
                "user", nicknameOf(userId),
                "avatar", avatarOf(userId, userCode),
                "content", safeContent,
                "likes", 0,
                "createdAt", Instant.now().toString()
        );
    }

    public Map<String, Object> toggleLike(String userCode, String commentCode) {
        long userId = requireUserId(userCode);
        long commentId = requireCommentId(commentCode);
        boolean liked = isCommentLiked(userId, commentId);
        if (liked) {
            jdbcTemplate.update("DELETE FROM video_comment_likes WHERE user_id = ? AND comment_id = ?", userId, commentId);
            jdbcTemplate.update("UPDATE video_comments SET likes_count = GREATEST(likes_count - 1, 0), updated_at = CURRENT_TIMESTAMP WHERE id = ?", commentId);
        } else {
            jdbcTemplate.update("INSERT IGNORE INTO video_comment_likes (user_id, comment_id) VALUES (?, ?)", userId, commentId);
            jdbcTemplate.update("UPDATE video_comments SET likes_count = likes_count + 1, updated_at = CURRENT_TIMESTAMP WHERE id = ?", commentId);
        }
        Long likes = jdbcTemplate.queryForObject("SELECT likes_count FROM video_comments WHERE id = ?", Long.class, commentId);
        return DemoDataService.mapOf(
                "commentId", commentCode,
                "liked", !liked,
                "likes", likes == null ? 0 : likes
        );
    }

    private Map<String, Object> mapComment(ResultSet resultSet, int rowNumber) throws SQLException {
        String userCode = resultSet.getString("user_code");
        String avatarObjectName = resultSet.getString("avatar_object_name");
        if (!StringUtils.hasText(avatarObjectName)) {
            avatarObjectName = "avatars/" + userCode + ".jpg";
        }
        return DemoDataService.mapOf(
                "id", resultSet.getString("comment_code"),
                "userId", userCode,
                "user", resultSet.getString("nickname"),
                "avatar", minioStorageService.mediaUrl(avatarObjectName),
                "content", resultSet.getString("content"),
                "likes", resultSet.getLong("likes_count"),
                "liked", resultSet.getInt("liked") == 1,
                "createdAt", resultSet.getTimestamp("created_at").toInstant().toString()
        );
    }

    private Long optionalUserId(String userCode) {
        if (!StringUtils.hasText(userCode)) {
            return null;
        }
        try {
            return jdbcTemplate.queryForObject("SELECT id FROM users WHERE user_code = ?", Long.class, userCode.trim());
        } catch (EmptyResultDataAccessException exception) {
            return null;
        }
    }

    private long requireUserId(String userCode) {
        Long userId = optionalUserId(userCode);
        if (userId == null) {
            throw new IllegalArgumentException("User not found");
        }
        return userId;
    }

    private long requireVideoId(String videoCode) {
        try {
            return jdbcTemplate.queryForObject("SELECT id FROM videos WHERE video_code = ?", Long.class, videoCode);
        } catch (EmptyResultDataAccessException exception) {
            throw new IllegalArgumentException("Video not found");
        }
    }

    private long requireCommentId(String commentCode) {
        try {
            return jdbcTemplate.queryForObject("SELECT id FROM video_comments WHERE comment_code = ?", Long.class, commentCode);
        } catch (EmptyResultDataAccessException exception) {
            throw new IllegalArgumentException("Comment not found");
        }
    }

    private boolean isCommentLiked(long userId, long commentId) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM video_comment_likes WHERE user_id = ? AND comment_id = ?",
                Integer.class,
                userId,
                commentId);
        return count != null && count > 0;
    }

    private String nicknameOf(long userId) {
        return jdbcTemplate.queryForObject("SELECT nickname FROM users WHERE id = ?", String.class, userId);
    }

    private String avatarOf(long userId, String userCode) {
        String avatarObjectName = jdbcTemplate.queryForObject("SELECT avatar_object_name FROM users WHERE id = ?", String.class, userId);
        if (!StringUtils.hasText(avatarObjectName)) {
            avatarObjectName = "avatars/" + userCode + ".jpg";
        }
        return minioStorageService.mediaUrl(avatarObjectName);
    }
}
