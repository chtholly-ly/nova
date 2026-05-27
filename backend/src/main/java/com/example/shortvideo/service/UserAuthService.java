package com.example.shortvideo.service;

import com.example.shortvideo.storage.MinioStorageService;
import jakarta.annotation.PostConstruct;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

@Service
public class UserAuthService {

    private static final int TOKEN_EXPIRES_IN_SECONDS = 7200;

    private final JdbcTemplate jdbcTemplate;
    private final MinioStorageService minioStorageService;
    private final UserFollowService userFollowService;
    private final UserTagEventKafkaPublisher userTagEventKafkaPublisher;
    private final PasswordEncoder passwordEncoder = new BCryptPasswordEncoder();

    public UserAuthService(
            JdbcTemplate jdbcTemplate,
            MinioStorageService minioStorageService,
            UserFollowService userFollowService,
            UserTagEventKafkaPublisher userTagEventKafkaPublisher) {
        this.jdbcTemplate = jdbcTemplate;
        this.minioStorageService = minioStorageService;
        this.userFollowService = userFollowService;
        this.userTagEventKafkaPublisher = userTagEventKafkaPublisher;
    }

    @PostConstruct
    public void ensureUsersTable() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS users (
                  id BIGINT PRIMARY KEY AUTO_INCREMENT,
                  user_code VARCHAR(64) NOT NULL UNIQUE,
                  account VARCHAR(80) NOT NULL UNIQUE,
                  password_hash VARCHAR(120) NOT NULL,
                  nickname VARCHAR(80) NOT NULL,
                  avatar_object_name VARCHAR(255) NULL,
                  bio VARCHAR(255) NULL,
                  douyin_id VARCHAR(64) NULL,
                  location VARCHAR(80) NULL,
                  age VARCHAR(32) NULL,
                  interest_tags VARCHAR(500) NULL,
                  followers_count BIGINT NOT NULL DEFAULT 0,
                  following_count BIGINT NOT NULL DEFAULT 0,
                  likes_count BIGINT NOT NULL DEFAULT 0,
                  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
                """);
        addColumnIfMissing("users", "interest_tags", "VARCHAR(500) NULL");
    }

    public Map<String, Object> register(String account, String password, String nickname) {
        String normalizedAccount = normalizeAccount(account);
        String normalizedPassword = normalizePassword(password);
        String normalizedNickname = normalizeNickname(nickname, normalizedAccount);

        if (findByAccount(normalizedAccount) != null) {
            throw new IllegalArgumentException("Account already exists");
        }

        DbUser user = createUser(normalizedAccount, normalizedPassword, normalizedNickname);
        return authPayload(user, false);
    }

    public Map<String, Object> login(String account, String password) {
        String normalizedAccount = normalizeAccount(account);
        String normalizedPassword = normalizePassword(password);
        DbUser user = findByAccount(normalizedAccount);
        if (user == null) {
            throw new IllegalArgumentException("Account not found");
        }
        if (!passwordMatches(normalizedPassword, user.passwordHash())) {
            throw new IllegalArgumentException("Invalid account or password");
        }
        upgradeLegacyPasswordHash(user, normalizedPassword);
        return authPayload(user, true);
    }

    public Map<String, Object> codeLogin(String account) {
        String normalizedAccount = normalizeAccount(account);
        DbUser user = findByAccount(normalizedAccount);
        if (user == null) {
            throw new IllegalArgumentException("Account not found");
        }
        return authPayload(user, true);
    }

    public Map<String, Object> publicProfile(String userCode, String viewerUserCode) {
        String normalizedUserCode = normalizeUserCode(userCode);
        DbUser user = findByUserCode(normalizedUserCode);
        if (user == null) {
            throw new IllegalArgumentException("User not found");
        }
        return authPayload(user, true, viewerUserCode);
    }

    public void requireAccountExists(String account) {
        String normalizedAccount = normalizeAccount(account);
        if (findByAccount(normalizedAccount) == null) {
            throw new IllegalArgumentException("Account not found");
        }
    }

    public void requireExistingUser(String userCode) {
        String normalizedUserCode = normalizeUserCode(userCode);
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM users WHERE user_code = ?",
                Integer.class,
                normalizedUserCode);
        if (count == null || count == 0) {
            throw new IllegalArgumentException("User not found");
        }
    }

    public void updateAvatarObjectName(String userCode, String objectName) {
        String normalizedUserCode = normalizeUserCode(userCode);
        if (!StringUtils.hasText(objectName)) {
            throw new IllegalArgumentException("Avatar object name is required");
        }
        int updated = jdbcTemplate.update(
                "UPDATE users SET avatar_object_name = ?, updated_at = CURRENT_TIMESTAMP WHERE user_code = ?",
                objectName.trim(),
                normalizedUserCode);
        if (updated == 0) {
            throw new IllegalArgumentException("User not found");
        }
    }

    public Map<String, Object> updateProfile(
            String userCode,
            String nickname,
            String douyinId,
            String bio,
            String location,
            String age,
            List<String> interestTags,
            String currentPassword,
            String newPassword
    ) {
        String normalizedUserCode = normalizeUserCode(userCode);
        DbUser user = findByUserCode(normalizedUserCode);
        if (user == null) {
            throw new IllegalArgumentException("User not found");
        }
        if (StringUtils.hasText(newPassword)) {
            String normalizedPassword = normalizePassword(newPassword);
            String normalizedCurrentPassword = currentPassword == null ? "" : currentPassword.trim();
            if (!passwordMatches(normalizedCurrentPassword, user.passwordHash())) {
                throw new IllegalArgumentException("Current password is invalid");
            }
            jdbcTemplate.update(
                    "UPDATE users SET password_hash = ?, updated_at = CURRENT_TIMESTAMP WHERE user_code = ?",
                    passwordEncoder.encode(normalizedPassword),
                    normalizedUserCode);
        }
        String oldTags = user.interestTags() == null ? "" : user.interestTags();
        String newTagsValue = serializeTags(interestTags);
        jdbcTemplate.update("""
                UPDATE users
                SET nickname = ?,
                    douyin_id = ?,
                    bio = ?,
                    location = ?,
                    age = ?,
                    interest_tags = ?,
                    updated_at = CURRENT_TIMESTAMP
                WHERE user_code = ?
                """,
                normalizeNickname(nickname, user.account()),
                normalizeOptional(douyinId, sanitizeDouyinId(user.account()), 64),
                normalizeOptional(bio, "Record my videos, recommendations and life moments.", 255),
                normalizeOptional(location, "Unset", 80),
                normalizeOptional(age, "Unset", 32),
                newTagsValue,
                normalizedUserCode);
        DbUser updated = findByUserCode(normalizedUserCode);
        if (updated == null) {
            throw new IllegalArgumentException("User not found");
        }
        String updatedTags = updated.interestTags() == null ? "" : updated.interestTags();
        if (!oldTags.equals(updatedTags)) {
            userTagEventKafkaPublisher.publishInterestTagsUpdated(
                    normalizedUserCode,
                    oldTags,
                    updatedTags,
                    parseTags(updatedTags));
        }
        return authPayload(updated, true);
    }

    private synchronized DbUser createUser(String account, String password, String nickname) {
        String userCode = nextUserCode();
        String avatarObjectName = "avatars/" + userCode + ".jpg";
        String douyinId = sanitizeDouyinId(account);
        String passwordHash = passwordEncoder.encode(password);

        try {
            jdbcTemplate.update("""
                    INSERT INTO users (
                      user_code, account, password_hash, nickname, avatar_object_name,
                      bio, douyin_id, location, age, interest_tags, followers_count, following_count, likes_count,
                      user_active_degree, follow_user_num, follow_user_num_range, fans_user_num,
                      fans_user_num_range, friend_user_num, friend_user_num_range,
                      register_days, register_days_range, onehot_features
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 0, 0,
                      'new_user', 0, '[0,10)', 0, '[0,10)', 0, '[0,10)', 0, '[0,7)', JSON_ARRAY())
                    """,
                    userCode,
                    account,
                    passwordHash,
                    nickname,
                    avatarObjectName,
                    "Record my videos, recommendations and life moments.",
                    douyinId,
                    "Unset",
                    "Unset",
                    "");
        } catch (DuplicateKeyException exception) {
            throw new IllegalArgumentException("Account already exists");
        }

        DbUser user = findByAccount(account);
        if (user == null) {
            throw new IllegalStateException("User registration failed");
        }
        return user;
    }

    private DbUser findByAccount(String account) {
        try {
            return jdbcTemplate.queryForObject("""
                    SELECT user_code, account, password_hash, nickname, avatar_object_name,
                           bio, douyin_id, location, age, interest_tags,
                           followers_count, following_count, likes_count
                    FROM users
                    WHERE account = ?
                    """, this::mapUser, account);
        } catch (EmptyResultDataAccessException exception) {
            return null;
        }
    }

    private DbUser findByUserCode(String userCode) {
        try {
            return jdbcTemplate.queryForObject("""
                    SELECT user_code, account, password_hash, nickname, avatar_object_name,
                           bio, douyin_id, location, age, interest_tags,
                           followers_count, following_count, likes_count
                    FROM users
                    WHERE user_code = ?
                    """, this::mapUser, userCode);
        } catch (EmptyResultDataAccessException exception) {
            return null;
        }
    }

    private DbUser mapUser(ResultSet resultSet, int rowNumber) throws SQLException {
        return new DbUser(
                resultSet.getString("user_code"),
                resultSet.getString("account"),
                resultSet.getString("password_hash"),
                resultSet.getString("nickname"),
                resultSet.getString("avatar_object_name"),
                resultSet.getString("bio"),
                resultSet.getString("douyin_id"),
                resultSet.getString("location"),
                resultSet.getString("age"),
                resultSet.getString("interest_tags"),
                resultSet.getLong("followers_count"),
                resultSet.getLong("following_count"),
                resultSet.getLong("likes_count")
        );
    }

    private boolean passwordMatches(String rawPassword, String storedHash) {
        if (!StringUtils.hasText(storedHash)) {
            return false;
        }
        if (isBcrypt(storedHash)) {
            return passwordEncoder.matches(rawPassword, storedHash);
        }
        return rawPassword.equals(storedHash);
    }

    private void upgradeLegacyPasswordHash(DbUser user, String rawPassword) {
        if (isBcrypt(user.passwordHash())) {
            return;
        }
        jdbcTemplate.update(
                "UPDATE users SET password_hash = ?, updated_at = CURRENT_TIMESTAMP WHERE user_code = ?",
                passwordEncoder.encode(rawPassword),
                user.userCode());
    }

    private boolean isBcrypt(String value) {
        return value.startsWith("$2a$") || value.startsWith("$2b$") || value.startsWith("$2y$");
    }

    private Map<String, Object> authPayload(DbUser user, boolean profileCompleted) {
        return authPayload(user, profileCompleted, null);
    }

    private Map<String, Object> authPayload(DbUser user, boolean profileCompleted, String viewerUserCode) {
        String avatarObjectName = StringUtils.hasText(user.avatarObjectName())
                ? user.avatarObjectName()
                : "avatars/" + user.userCode() + ".jpg";
        long followers = userFollowService.followersCount(user.userCode());
        long following = userFollowService.followingCount(user.userCode());
        long likes = userFollowService.authorLikesCount(user.userCode());
        return DemoDataService.mapOf(
                "userId", user.userCode(),
                "account", user.account(),
                "nickname", user.nickname(),
                "avatar", minioStorageService.mediaUrl(avatarObjectName),
                "bio", valueOrDefault(user.bio(), "Record my videos, recommendations and life moments."),
                "douyinId", valueOrDefault(user.douyinId(), sanitizeDouyinId(user.account())),
                "location", valueOrDefault(user.location(), "Unset"),
                "age", valueOrDefault(user.age(), "Unset"),
                "tags", parseTags(user.interestTags()),
                "followers", followers,
                "following", following,
                "likes", likes,
                "followed", userFollowService.isFollowing(viewerUserCode, user.userCode()),
                "token", "db-token-" + UUID.randomUUID(),
                "expiresIn", TOKEN_EXPIRES_IN_SECONDS,
                "profileCompleted", profileCompleted
        );
    }

    private String normalizeAccount(String account) {
        String normalized = account == null ? "" : account.trim();
        if (!StringUtils.hasText(normalized)) {
            throw new IllegalArgumentException("Account is required");
        }
        if (normalized.length() > 80) {
            throw new IllegalArgumentException("Account is too long");
        }
        return normalized.contains("@") ? normalized.toLowerCase(Locale.ROOT) : normalized;
    }

    private String normalizePassword(String password) {
        String normalized = password == null ? "" : password.trim();
        if (normalized.length() < 6) {
            throw new IllegalArgumentException("Password must be at least 6 characters");
        }
        if (normalized.length() > 72) {
            throw new IllegalArgumentException("Password must be at most 72 characters");
        }
        return normalized;
    }

    private String normalizeUserCode(String userCode) {
        String normalized = userCode == null ? "" : userCode.trim();
        if (!StringUtils.hasText(normalized)) {
            throw new IllegalArgumentException("User id is required");
        }
        if (normalized.length() > 64) {
            throw new IllegalArgumentException("User id is too long");
        }
        return normalized;
    }

    private String normalizeNickname(String nickname, String account) {
        String normalized = nickname == null ? "" : nickname.trim();
        if (!StringUtils.hasText(normalized)) {
            normalized = displayNameOf(account);
        }
        if (normalized.length() > 80) {
            throw new IllegalArgumentException("Nickname is too long");
        }
        return normalized;
    }

    private String normalizeOptional(String value, String fallback, int maxLength) {
        String normalized = value == null ? "" : value.trim();
        if (!StringUtils.hasText(normalized)) {
            normalized = fallback;
        }
        if (normalized.length() > maxLength) {
            throw new IllegalArgumentException("Profile field is too long");
        }
        return normalized;
    }

    private String displayNameOf(String account) {
        int atIndex = account.indexOf('@');
        return atIndex > 0 ? account.substring(0, atIndex) : account;
    }

    private String sanitizeDouyinId(String account) {
        return account.replaceAll("[^a-zA-Z0-9_]", "_");
    }

    private String valueOrDefault(String value, String fallback) {
        return StringUtils.hasText(value) ? value : fallback;
    }

    private void addColumnIfMissing(String tableName, String columnName, String definition) {
        if (!columnExists(tableName, columnName)) {
            jdbcTemplate.execute("ALTER TABLE " + tableName + " ADD COLUMN " + columnName + " " + definition);
        }
    }

    private boolean columnExists(String tableName, String columnName) {
        Integer count = jdbcTemplate.queryForObject("""
                SELECT COUNT(*)
                FROM INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_SCHEMA = DATABASE()
                  AND TABLE_NAME = ?
                  AND COLUMN_NAME = ?
                """, Integer.class, tableName, columnName);
        return count != null && count > 0;
    }

    private String serializeTags(List<String> tags) {
        if (tags == null) {
            return "";
        }
        LinkedHashSet<String> cleaned = new LinkedHashSet<>();
        for (String tag : tags) {
            if (!StringUtils.hasText(tag)) {
                continue;
            }
            String safeTag = tag.trim().replace("|", "");
            if (StringUtils.hasText(safeTag) && safeTag.length() <= 40) {
                cleaned.add(safeTag);
            }
        }
        return String.join("|", cleaned);
    }

    private List<String> parseTags(String rawTags) {
        if (!StringUtils.hasText(rawTags)) {
            return List.of();
        }
        return Arrays.stream(rawTags.split("\\|"))
                .map(String::trim)
                .filter(StringUtils::hasText)
                .distinct()
                .toList();
    }

    private String nextUserCode() {
        Long maxNumber = jdbcTemplate.queryForObject("""
                SELECT COALESCE(MAX(CAST(SUBSTRING(user_code, 2) AS UNSIGNED)), 0)
                FROM users
                WHERE user_code REGEXP '^u[0-9]+$'
                """, Long.class);
        Integer maxWidth = jdbcTemplate.queryForObject("""
                SELECT COALESCE(MAX(CHAR_LENGTH(user_code) - 1), 4)
                FROM users
                WHERE user_code REGEXP '^u[0-9]+$'
                """, Integer.class);
        long nextNumber = (maxNumber == null ? 0 : maxNumber) + 1;
        int width = Math.max(Math.max(maxWidth == null ? 4 : maxWidth, 4), String.valueOf(nextNumber).length());
        return "u" + String.format("%0" + width + "d", nextNumber);
    }

    private record DbUser(
            String userCode,
            String account,
            String passwordHash,
            String nickname,
            String avatarObjectName,
            String bio,
            String douyinId,
            String location,
            String age,
            String interestTags,
            long followersCount,
            long followingCount,
            long likesCount
    ) {
    }
}
