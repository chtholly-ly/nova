package com.example.shortvideo.service;

import com.example.shortvideo.recommendation.RecommendationModelClient;
import com.example.shortvideo.storage.MinioStorageService;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Service
public class DemoDataService {

    private final RecommendationModelClient recommendationModelClient;
    private final MinioStorageService minioStorageService;

    public DemoDataService(RecommendationModelClient recommendationModelClient, MinioStorageService minioStorageService) {
        this.recommendationModelClient = recommendationModelClient;
        this.minioStorageService = minioStorageService;
    }

    public Map<String, Object> currentUser() {
        return mapOf(
                "id", "u10001",
                "nickname", "数据流玩家",
                "avatar", minioStorageService.mediaUrl("avatars/u10001.jpg"),
                "bio", "喜欢城市记录、科技生活和音乐现场",
                "tags", List.of("城市漫游", "AI", "运动", "电子音乐"),
                "followers", 12890,
                "following", 256,
                "likes", 345678,
                "collections", 42
        );
    }

    public List<Map<String, Object>> feed(String scene, String userId) {
        List<Map<String, Object>> videos = new ArrayList<>(List.of(
                video("v1001", "城市夜跑 12 公里", "林间风", "运动", "因为你常点赞运动类内容", 238000, 15200, 943, false),
                video("v1002", "三分钟看懂实时推荐链路", "架构笔记", "科技", "你的 AI 和后端兴趣标签匹配", 128000, 9300, 611, false),
                video("v1003", "周末 livehouse 片段", "夜航船", "音乐", "同城热度上升", 378000, 40100, 1788, true),
                video("v1004", "手冲咖啡慢动作", "小岛咖啡", "生活", "相似用户正在收藏", 87000, 5200, 205, false),
                video("v1005", "杭州西湖晨雾", "城市漫游者", "旅行", "热点推荐", 540000, 69000, 3220, false)
        ));
        videos.addAll(List.of(
                video("v1006", "Local demo video v1006", "Nova Creator", "sports", "Local media synchronized from MinIO", 213000, 12800, 620, false),
                video("v1007", "Local demo video v1007", "Nova Creator", "tech", "Local media synchronized from MinIO", 187000, 10600, 540, false),
                video("v1008", "Local demo video v1008", "Nova Creator", "music", "Local media synchronized from MinIO", 199000, 14300, 710, false),
                video("v1009", "Local demo video v1009", "Nova Creator", "life", "Local media synchronized from MinIO", 165000, 8900, 421, false),
                video("v1010", "Local demo video v1010", "Nova Creator", "travel", "Local media synchronized from MinIO", 246000, 18300, 932, false),
                video("v1011", "Local demo video v1011", "Nova Creator", "life", "Local media synchronized from MinIO", 221000, 15000, 806, false)
        ));
        List<String> rankedIds = recommendationModelClient.rank(userId, videos.stream().map(v -> (String) v.get("id")).toList());
        return rankedIds.stream()
                .flatMap(id -> videos.stream().filter(video -> id.equals(video.get("id"))))
                .toList();
    }

    public List<Map<String, Object>> hotVideos() {
        return feed("hot", "anonymous").stream()
                .sorted((left, right) -> Integer.compare((Integer) right.get("likes"), (Integer) left.get("likes")))
                .toList();
    }

    public List<Map<String, Object>> recommendedUsers() {
        return List.of(
                mapOf("id", "u2001", "nickname", "Flink 实验室", "reason", "你关注了实时计算话题", "fans", 56120),
                mapOf("id", "u2002", "nickname", "剪辑小课", "reason", "你最近上传过视频", "fans", 89100),
                mapOf("id", "u2003", "nickname", "城市观察", "reason", "与你有 5 个共同兴趣标签", "fans", 34200)
        );
    }

    public Map<String, Object> userLibrary(String userId) {
        return mapOf(
                "liked", feed("liked", userId).stream().limit(4).toList(),
                "collected", hotVideos().stream().limit(4).toList()
        );
    }

    public List<Map<String, Object>> comments(String videoId) {
        return List.of(
                mapOf("id", "c1", "videoId", videoId, "user", "Mars", "content", "这个节奏很好，推荐流可以多来点。", "likes", 81),
                mapOf("id", "c2", "videoId", videoId, "user", "晨光", "content", "封面很抓人，想看幕后。", "likes", 27)
        );
    }

    public List<Map<String, Object>> categories() {
        return List.of(
                mapOf("code", "sports", "name", "运动", "weight", 0.82),
                mapOf("code", "tech", "name", "科技", "weight", 0.91),
                mapOf("code", "music", "name", "音乐", "weight", 0.75),
                mapOf("code", "life", "name", "生活", "weight", 0.67),
                mapOf("code", "travel", "name", "旅行", "weight", 0.58)
        );
    }

    public List<Map<String, Object>> search(String keyword, String type) {
        String normalized = keyword == null || keyword.isBlank() ? "推荐" : keyword.trim();
        return feed("search", "anonymous").stream()
                .filter(video -> video.get("title").toString().contains(normalized)
                        || video.get("category").toString().contains(normalized)
                        || "推荐".equals(normalized))
                .map(video -> mapOf("type", "video", "title", video.get("title"), "summary", video.get("reason"), "targetId", video.get("id")))
                .toList();
    }

    public Map<String, Object> adForSlot(String slot) {
        return mapOf(
                "slot", slot,
                "campaignId", "ad-2026-0508-01",
                "title", "创作者成长计划",
                "description", "面向视频上传、直播转化和内容推荐广告的商业化占位模块",
                "cta", "查看方案",
                "conversionGoal", "creator_signup"
        );
    }

    private Map<String, Object> video(String id, String title, String author, String category, String reason,
                                      int views, int likes, int comments, boolean live) {
        return mapOf(
                "id", id,
                "title", title,
                "author", author,
                "authorAvatar", minioStorageService.mediaUrl("avatars/" + id + ".jpg"),
                "videoUrl", minioStorageService.mediaUrl("videos/" + id + ".mp4"),
                "coverUrl", minioStorageService.mediaUrl("covers/" + id + ".jpg"),
                "category", category,
                "tags", List.of(category, "短视频", live ? "直播" : "自动播放"),
                "reason", reason,
                "views", views,
                "likes", likes,
                "comments", comments,
                "shares", Math.max(100, comments / 2),
                "durationMs", durationMsOf(id),
                "collected", false,
                "live", live
        );
    }

    private long durationMsOf(String id) {
        return switch (id) {
            case "v1001" -> 294_483;
            case "v1002" -> 96_617;
            case "v1003" -> 75_833;
            case "v1004" -> 121_583;
            case "v1005" -> 90_033;
            case "v1006" -> 71_707;
            case "v1007" -> 99_950;
            case "v1008" -> 63_367;
            case "v1009" -> 123_750;
            case "v1010" -> 275_392;
            case "v1011" -> 119_867;
            default -> 0;
        };
    }

    public static Map<String, Object> mapOf(Object... keyValues) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            map.put(String.valueOf(keyValues[i]), keyValues[i + 1]);
        }
        return map;
    }
}
