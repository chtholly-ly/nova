package com.example.shortvideo.controller;

import com.example.shortvideo.common.ApiResponse;
import com.example.shortvideo.service.DemoDataService;
import com.example.shortvideo.service.ElasticsearchVideoSearchService;
import com.example.shortvideo.service.UserAuthService;
import com.example.shortvideo.service.VideoCatalogService;
import com.example.shortvideo.storage.MinioStorageService;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;

import java.util.Map;

@RestController
@RequestMapping("/api/uploads")
public class UploadController {

    private final MinioStorageService minioStorageService;
    private final UserAuthService userAuthService;
    private final VideoCatalogService videoCatalogService;
    private final ElasticsearchVideoSearchService elasticsearchVideoSearchService;

    public UploadController(
            MinioStorageService minioStorageService,
            UserAuthService userAuthService,
            VideoCatalogService videoCatalogService,
            ElasticsearchVideoSearchService elasticsearchVideoSearchService
    ) {
        this.minioStorageService = minioStorageService;
        this.userAuthService = userAuthService;
        this.videoCatalogService = videoCatalogService;
        this.elasticsearchVideoSearchService = elasticsearchVideoSearchService;
    }

    @PostMapping(value = "/video", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public ApiResponse<Map<String, Object>> uploadVideo(
            @RequestParam MultipartFile file,
            @RequestParam(defaultValue = "Untitled video") String title,
            @RequestParam(defaultValue = "life") String category,
            @RequestParam(required = false) String description,
            @RequestParam(required = false) String tags,
            @RequestParam(required = false) String videoType,
            @RequestParam(name = "private", required = false) String privateFlag,
            @RequestParam(defaultValue = "u10001") String userId
    ) {
        String videoId = videoCatalogService.nextVideoCode();
        String safeUserId = userId == null ? "" : userId.trim();
        userAuthService.requireExistingUser(safeUserId);
        String objectName = minioStorageService.uploadVideo(file);
        String safeVideoType = videoType == null || videoType.isBlank() ? category : videoType;
        boolean privateVideo = privateFlag != null && !privateFlag.isBlank();
        var savedTags = videoCatalogService.saveUploadedVideo(videoId, safeUserId, title, description, category, tags, safeVideoType, objectName, privateVideo);
        if (!privateVideo) {
            elasticsearchVideoSearchService.indexVideo(videoId);
        }
        return ApiResponse.created(DemoDataService.mapOf(
                "videoId", videoId,
                "title", title,
                "description", description,
                "category", category,
                "tags", savedTags,
                "videoType", safeVideoType,
                "visibility", privateVideo ? "private" : "public",
                "originalFilename", file.getOriginalFilename(),
                "size", file.getSize(),
                "objectName", objectName,
                "videoUrl", minioStorageService.mediaUrl(objectName),
                "coverTaskId", "cover-" + videoId,
                "transcodeTaskId", "transcode-" + videoId,
                "status", "PROCESSING"
        ));
    }

    @PostMapping("/cover")
    public ApiResponse<Map<String, Object>> generateCover(@RequestParam String videoId) {
        return ApiResponse.ok(DemoDataService.mapOf(
                "videoId", videoId,
                "coverUrl", minioStorageService.mediaUrl("covers/" + videoId + ".jpg"),
                "strategy", "first_key_frame"
        ));
    }

    @PostMapping(value = "/avatar", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public ApiResponse<Map<String, Object>> uploadAvatar(
            @RequestParam MultipartFile file,
            @RequestParam(defaultValue = "u10001") String userId
    ) {
        String safeUserId = userId == null ? "" : userId.trim();
        userAuthService.requireExistingUser(safeUserId);
        String objectName = minioStorageService.uploadAvatar(file, safeUserId);
        userAuthService.updateAvatarObjectName(safeUserId, objectName);
        return ApiResponse.created(DemoDataService.mapOf(
                "userId", safeUserId,
                "objectName", objectName,
                "avatar", minioStorageService.mediaUrl(objectName)
        ));
    }
}
