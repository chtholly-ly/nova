package com.example.shortvideo.controller;

import com.example.shortvideo.common.ApiResponse;
import com.example.shortvideo.recommendation.RecommendationPipelineService;
import com.example.shortvideo.realtime.BehaviorEvent;
import com.example.shortvideo.realtime.BehaviorEventPublisher;
import com.example.shortvideo.service.BehaviorLogService;
import com.example.shortvideo.service.DemoDataService;
import com.example.shortvideo.service.UserFollowService;
import com.example.shortvideo.service.UserVideoInteractionService;
import com.example.shortvideo.service.VideoCatalogService;
import com.example.shortvideo.service.VideoCommentService;
import com.example.shortvideo.service.VideoRankingCacheService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/videos")
public class VideoController {

    private final DemoDataService demoDataService;
    private final BehaviorEventPublisher behaviorEventPublisher;
    private final BehaviorLogService behaviorLogService;
    private final UserFollowService userFollowService;
    private final UserVideoInteractionService userVideoInteractionService;
    private final VideoCatalogService videoCatalogService;
    private final VideoCommentService videoCommentService;
    private final VideoRankingCacheService videoRankingCacheService;
    private final RecommendationPipelineService recommendationPipelineService;

    public VideoController(
            DemoDataService demoDataService,
            BehaviorEventPublisher behaviorEventPublisher,
            BehaviorLogService behaviorLogService,
            UserFollowService userFollowService,
            UserVideoInteractionService userVideoInteractionService,
            VideoCatalogService videoCatalogService,
            VideoCommentService videoCommentService,
            VideoRankingCacheService videoRankingCacheService,
            RecommendationPipelineService recommendationPipelineService
    ) {
        this.demoDataService = demoDataService;
        this.behaviorEventPublisher = behaviorEventPublisher;
        this.behaviorLogService = behaviorLogService;
        this.userFollowService = userFollowService;
        this.userVideoInteractionService = userVideoInteractionService;
        this.videoCatalogService = videoCatalogService;
        this.videoCommentService = videoCommentService;
        this.videoRankingCacheService = videoRankingCacheService;
        this.recommendationPipelineService = recommendationPipelineService;
    }

    @GetMapping("/feed")
    public ApiResponse<List<Map<String, Object>>> feed(
            @RequestParam(defaultValue = "home") String scene,
            @RequestParam(required = false) String userId
    ) {
        boolean followScene = "follow".equalsIgnoreCase(scene);
        boolean recommendScene = "recommend".equalsIgnoreCase(scene) || "recommendation".equalsIgnoreCase(scene);
        List<Map<String, Object>> videos;
        if (followScene && userId != null && !userId.isBlank()) {
            videos = videoCatalogService.followingFeed(userId, 100);
            if (videos.isEmpty()) {
                videos = List.of();
            }
        } else if (recommendScene) {
            videos = recommendationPipelineService.feed(userId, () -> {
                List<Map<String, Object>> fallback = videoCatalogService.publicFeed(100);
                return fallback.isEmpty() ? demoDataService.feed(scene, userId) : fallback;
            });
        } else {
            videos = videoCatalogService.publicFeed(100);
            if (videos.isEmpty()) {
                videos = demoDataService.feed(scene, userId);
            }
        }
        videos = withFollowStatus(videos, userId);
        videos.forEach(video -> behaviorLogService.recordExposure(userId, video, scene));
        return ApiResponse.ok(videos);
    }

    @GetMapping("/top-viewed-cache")
    public ApiResponse<List<Map<String, Object>>> topViewedCache() {
        return ApiResponse.ok(videoRankingCacheService.topViewedTop10Percent());
    }

    private List<Map<String, Object>> withFollowStatus(List<Map<String, Object>> videos, String viewerUserId) {
        if (viewerUserId == null || viewerUserId.isBlank()) {
            return videos;
        }
        return videos.stream().map(video -> {
            Map<String, Object> copy = new HashMap<>(video);
            Object authorId = video.get("authorId");
            boolean followed = authorId != null && userFollowService.isFollowing(viewerUserId, String.valueOf(authorId));
            copy.put("followed", followed);
            return copy;
        }).toList();
    }

    @GetMapping("/{videoId}/playback")
    public ApiResponse<Map<String, Object>> playback(
            @PathVariable String videoId,
            @RequestParam(required = false) String userId
    ) {
        publish(userId, videoId, "play", Map.of("source", "playback"));
        Map<String, Object> viewResult = videoCatalogService.incrementViews(videoId);
        videoRankingCacheService.refreshTopViewedTop10Percent();
        return ApiResponse.ok(DemoDataService.mapOf(
                "videoId", videoId,
                "autoPlay", true,
                "danmakuEnabled", true,
                "views", viewResult.get("views"),
                "streamUrl", "https://interactive-examples.mdn.mozilla.net/media/cc0-videos/flower.mp4",
                "liveStreamUrl", "https://example.com/live/" + videoId + ".m3u8"
        ));
    }

    @PostMapping("/{videoId}/view")
    public ApiResponse<Map<String, Object>> view(
            @PathVariable String videoId,
            @RequestParam(required = false) String userId
    ) {
        publish(userId, videoId, "play", Map.of("source", "video-play"));
        Map<String, Object> viewResult = videoCatalogService.incrementViews(videoId);
        videoRankingCacheService.refreshTopViewedTop10Percent();
        return ApiResponse.ok(viewResult);
    }

    @GetMapping("/{videoId}/comments")
    public ApiResponse<List<Map<String, Object>>> comments(
            @PathVariable String videoId,
            @RequestParam(required = false) String userId
    ) {
        List<Map<String, Object>> comments = videoCommentService.comments(videoId, userId);
        return ApiResponse.ok(comments.isEmpty() ? demoDataService.comments(videoId) : comments);
    }

    @PostMapping("/{videoId}/like")
    public ApiResponse<Map<String, Object>> like(
            @PathVariable String videoId,
            @RequestParam(required = false) String userId
    ) {
        publish(userId, videoId, "like", Map.of());
        return ApiResponse.ok(userVideoInteractionService.toggleLike(userId, videoId));
    }

    @PostMapping("/{videoId}/collect")
    public ApiResponse<Map<String, Object>> collect(
            @PathVariable String videoId,
            @RequestParam(required = false) String userId
    ) {
        publish(userId, videoId, "collect", Map.of());
        return ApiResponse.ok(userVideoInteractionService.toggleCollect(userId, videoId));
    }

    @PostMapping("/{videoId}/history")
    public ApiResponse<Map<String, Object>> history(
            @PathVariable String videoId,
            @RequestParam String userId
    ) {
        publish(userId, videoId, "watch", Map.of("source", "profile-history"));
        return ApiResponse.ok(userVideoInteractionService.recordWatchHistory(userId, videoId));
    }

    @PostMapping("/{videoId}/later")
    public ApiResponse<Map<String, Object>> later(
            @PathVariable String videoId,
            @RequestParam String userId
    ) {
        publish(userId, videoId, "watch_later", Map.of());
        return ApiResponse.ok(userVideoInteractionService.toggleWatchLater(userId, videoId));
    }

    @DeleteMapping("/{videoId}/history")
    public ApiResponse<Map<String, Object>> deleteHistory(
            @PathVariable String videoId,
            @RequestParam String userId
    ) {
        userVideoInteractionService.deleteWatchHistory(userId, videoId);
        return ApiResponse.ok(DemoDataService.mapOf("videoId", videoId, "deleted", true));
    }

    @PostMapping("/{videoId}/share")
    public ApiResponse<Map<String, Object>> share(
            @PathVariable String videoId,
            @RequestParam(required = false) String userId
    ) {
        publish(userId, videoId, "share", Map.of("channel", "link"));
        return ApiResponse.ok(videoCatalogService.incrementShares(videoId));
    }

    @PostMapping("/{videoId}/visibility")
    public ApiResponse<Map<String, Object>> visibility(
            @PathVariable String videoId,
            @RequestParam String userId,
            @RequestParam(name = "private", defaultValue = "false") boolean privateVideo
    ) {
        videoCatalogService.updateVisibility(videoId, userId, privateVideo);
        return ApiResponse.ok(DemoDataService.mapOf(
                "videoId", videoId,
                "visibility", privateVideo ? "private" : "public"
        ));
    }

    @PostMapping("/{videoId}/comments")
    public ApiResponse<Map<String, Object>> addComment(
            @PathVariable String videoId,
            @RequestParam(required = false) String userId,
            @RequestBody CommentRequest request
    ) {
        publish(userId, videoId, "comment", Map.of("contentLength", request.content().length()));
        return ApiResponse.created(videoCommentService.addComment(userId, videoId, request.content()));
    }

    @PostMapping("/comments/{commentId}/like")
    public ApiResponse<Map<String, Object>> likeComment(
            @PathVariable String commentId,
            @RequestParam String userId
    ) {
        return ApiResponse.ok(videoCommentService.toggleLike(userId, commentId));
    }

    private void publish(String userId, String videoId, String eventType, Map<String, Object> properties) {
        behaviorEventPublisher.publish(new BehaviorEvent(
                "e-" + UUID.randomUUID(),
                userId,
                videoId,
                eventType,
                properties,
                Instant.now()
        ));
    }

    public record CommentRequest(String content) {
    }
}
