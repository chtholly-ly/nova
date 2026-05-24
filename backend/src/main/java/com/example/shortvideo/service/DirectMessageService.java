package com.example.shortvideo.service;

import com.example.shortvideo.storage.MinioStorageService;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
public class DirectMessageService {

    private final JdbcTemplate jdbcTemplate;
    private final MinioStorageService minioStorageService;

    public DirectMessageService(JdbcTemplate jdbcTemplate, MinioStorageService minioStorageService) {
        this.jdbcTemplate = jdbcTemplate;
        this.minioStorageService = minioStorageService;
    }

    public List<Map<String, Object>> conversations(String userCode) {
        long userId = requireUserId(userCode);
        List<ConversationRow> rows = jdbcTemplate.query("""
                SELECT message.message_code, message.content, message.created_at, message.sender_id,
                       other_user.user_code, other_user.nickname, other_user.avatar_object_name,
                       CASE WHEN message.recipient_id = ? AND message.read_at IS NULL THEN 1 ELSE 0 END AS unread
                FROM direct_messages message
                JOIN users other_user
                  ON other_user.id = CASE WHEN message.sender_id = ? THEN message.recipient_id ELSE message.sender_id END
                WHERE message.sender_id = ? OR message.recipient_id = ?
                ORDER BY message.created_at DESC, message.id DESC
                """, this::mapConversationRow, userId, userId, userId, userId);
        Map<String, Map<String, Object>> conversations = new LinkedHashMap<>();
        for (ConversationRow row : rows) {
            Map<String, Object> existing = conversations.get(row.userCode());
            if (existing == null) {
                conversations.put(row.userCode(), DemoDataService.mapOf(
                        "id", row.userCode(),
                        "name", row.nickname(),
                        "avatar", avatarUrl(row.avatarObjectName(), row.userCode()),
                        "text", row.content(),
                        "time", row.createdAt(),
                        "updatedAt", row.createdAt(),
                        "mine", row.senderId() == userId,
                        "unread", row.unread()
                ));
            } else if (row.unread()) {
                existing.put("unread", true);
            }
        }
        return new ArrayList<>(conversations.values());
    }

    public List<Map<String, Object>> thread(String userCode, String targetUserCode) {
        long userId = requireUserId(userCode);
        long targetId = requireUserId(targetUserCode);
        jdbcTemplate.update("""
                UPDATE direct_messages
                SET read_at = CURRENT_TIMESTAMP
                WHERE sender_id = ? AND recipient_id = ? AND read_at IS NULL
                """, targetId, userId);
        return jdbcTemplate.query("""
                SELECT message.message_code, message.content, message.created_at,
                       sender.user_code AS sender_code, sender.nickname AS sender_name, sender.avatar_object_name AS sender_avatar,
                       recipient.user_code AS recipient_code
                FROM direct_messages message
                JOIN users sender ON sender.id = message.sender_id
                JOIN users recipient ON recipient.id = message.recipient_id
                WHERE (message.sender_id = ? AND message.recipient_id = ?)
                   OR (message.sender_id = ? AND message.recipient_id = ?)
                ORDER BY message.created_at ASC, message.id ASC
                """, (resultSet, rowNumber) -> mapMessage(resultSet, userCode), userId, targetId, targetId, userId);
    }

    public Map<String, Object> send(String senderUserCode, String recipientUserCode, String content) {
        if (!StringUtils.hasText(content)) {
            throw new IllegalArgumentException("Message content is required");
        }
        long senderId = requireUserId(senderUserCode);
        long recipientId = requireUserId(recipientUserCode);
        if (senderId == recipientId) {
            throw new IllegalArgumentException("Cannot send a message to yourself");
        }
        String safeContent = content.trim();
        if (safeContent.length() > 1000) {
            safeContent = safeContent.substring(0, 1000);
        }
        String messageCode = "dm-" + UUID.randomUUID();
        jdbcTemplate.update("""
                INSERT INTO direct_messages (message_code, sender_id, recipient_id, content)
                VALUES (?, ?, ?, ?)
                """, messageCode, senderId, recipientId, safeContent);
        return DemoDataService.mapOf(
                "id", messageCode,
                "senderId", senderUserCode,
                "recipientId", recipientUserCode,
                "content", safeContent,
                "mine", true,
                "createdAt", Instant.now().toString()
        );
    }

    private ConversationRow mapConversationRow(ResultSet resultSet, int rowNumber) throws SQLException {
        return new ConversationRow(
                resultSet.getString("message_code"),
                resultSet.getString("user_code"),
                resultSet.getString("nickname"),
                resultSet.getString("avatar_object_name"),
                resultSet.getString("content"),
                toInstantString(resultSet.getTimestamp("created_at")),
                resultSet.getLong("sender_id"),
                resultSet.getInt("unread") == 1
        );
    }

    private Map<String, Object> mapMessage(ResultSet resultSet, String currentUserCode) throws SQLException {
        String senderCode = resultSet.getString("sender_code");
        return DemoDataService.mapOf(
                "id", resultSet.getString("message_code"),
                "senderId", senderCode,
                "recipientId", resultSet.getString("recipient_code"),
                "senderName", resultSet.getString("sender_name"),
                "senderAvatar", avatarUrl(resultSet.getString("sender_avatar"), senderCode),
                "content", resultSet.getString("content"),
                "mine", senderCode.equals(currentUserCode),
                "createdAt", toInstantString(resultSet.getTimestamp("created_at"))
        );
    }

    private long requireUserId(String userCode) {
        if (!StringUtils.hasText(userCode)) {
            throw new IllegalArgumentException("User not found");
        }
        try {
            return jdbcTemplate.queryForObject("SELECT id FROM users WHERE user_code = ?", Long.class, userCode.trim());
        } catch (EmptyResultDataAccessException exception) {
            throw new IllegalArgumentException("User not found");
        }
    }

    private String avatarUrl(String avatarObjectName, String userCode) {
        String objectName = StringUtils.hasText(avatarObjectName) ? avatarObjectName : "avatars/" + userCode + ".jpg";
        return minioStorageService.mediaUrl(objectName);
    }

    private String toInstantString(Timestamp timestamp) {
        return timestamp == null ? Instant.now().toString() : timestamp.toInstant().toString();
    }

    private record ConversationRow(
            String messageCode,
            String userCode,
            String nickname,
            String avatarObjectName,
            String content,
            String createdAt,
            long senderId,
            boolean unread
    ) {
    }
}
