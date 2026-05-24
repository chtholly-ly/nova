package com.example.shortvideo.service;

import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.Map;

@Service
public class UserFollowService {

    private final JdbcTemplate jdbcTemplate;

    public UserFollowService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public Map<String, Object> toggleFollow(String followerUserCode, String targetUserCode) {
        long followerId = requireUserId(followerUserCode);
        long targetId = requireUserId(targetUserCode);
        if (followerId == targetId) {
            throw new IllegalArgumentException("Cannot follow yourself");
        }
        boolean followed = isFollowing(followerId, targetId);
        if (followed) {
            jdbcTemplate.update("DELETE FROM `follow` WHERE follower_id = ? AND followed_id = ?", followerId, targetId);
        } else {
            jdbcTemplate.update("INSERT IGNORE INTO `follow` (follower_id, followed_id) VALUES (?, ?)", followerId, targetId);
        }
        syncCounters(followerId);
        syncCounters(targetId);
        return status(followerUserCode, targetUserCode);
    }

    public Map<String, Object> status(String viewerUserCode, String targetUserCode) {
        Long viewerId = optionalUserId(viewerUserCode);
        long targetId = requireUserId(targetUserCode);
        boolean followed = viewerId != null && viewerId != targetId && isFollowing(viewerId, targetId);
        return DemoDataService.mapOf(
                "targetUserId", targetUserCode,
                "following", followed,
                "followers", countFollowers(targetId),
                "followingCount", countFollowing(targetId),
                "likes", countAuthorLikes(targetUserCode)
        );
    }

    public boolean isFollowing(String viewerUserCode, String targetUserCode) {
        Long viewerId = optionalUserId(viewerUserCode);
        Long targetId = optionalUserId(targetUserCode);
        return viewerId != null && targetId != null && viewerId.longValue() != targetId.longValue() && isFollowing(viewerId, targetId);
    }

    public long followersCount(String userCode) {
        return countFollowers(requireUserId(userCode));
    }

    public long followingCount(String userCode) {
        return countFollowing(requireUserId(userCode));
    }

    public long authorLikesCount(String userCode) {
        return countAuthorLikes(userCode);
    }

    private boolean isFollowing(long followerId, long targetId) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM `follow` WHERE follower_id = ? AND followed_id = ?",
                Integer.class,
                followerId,
                targetId);
        return count != null && count > 0;
    }

    private long countFollowers(long userId) {
        Long count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM `follow` WHERE followed_id = ?", Long.class, userId);
        return count == null ? 0 : count;
    }

    private long countFollowing(long userId) {
        Long count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM `follow` WHERE follower_id = ?", Long.class, userId);
        return count == null ? 0 : count;
    }

    private long countAuthorLikes(String userCode) {
        Long count = jdbcTemplate.queryForObject("""
                SELECT COALESCE(SUM(likes_count), 0)
                FROM videos
                WHERE author_user_code = ?
                """, Long.class, userCode);
        return count == null ? 0 : count;
    }

    private void syncCounters(long userId) {
        jdbcTemplate.update("""
                UPDATE users
                SET followers_count = (SELECT COUNT(*) FROM `follow` WHERE followed_id = ?),
                    following_count = (SELECT COUNT(*) FROM `follow` WHERE follower_id = ?),
                    follow_user_num = (SELECT COUNT(*) FROM `follow` WHERE follower_id = ?),
                    fans_user_num = (SELECT COUNT(*) FROM `follow` WHERE followed_id = ?),
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = ?
                """, userId, userId, userId, userId, userId);
    }

    private Long optionalUserId(String userCode) {
        if (userCode == null || userCode.isBlank()) {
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
}
