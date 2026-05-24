package com.example.shortvideo.controller;

import com.example.shortvideo.common.ApiResponse;
import com.example.shortvideo.service.DemoDataService;
import com.example.shortvideo.service.UserAuthService;
import com.example.shortvideo.service.UserVideoInteractionService;
import com.example.shortvideo.service.VideoCatalogService;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/users")
public class UserController {

    private final DemoDataService demoDataService;
    private final UserAuthService userAuthService;
    private final UserVideoInteractionService userVideoInteractionService;
    private final VideoCatalogService videoCatalogService;

    public UserController(
            DemoDataService demoDataService,
            UserAuthService userAuthService,
            UserVideoInteractionService userVideoInteractionService,
            VideoCatalogService videoCatalogService
    ) {
        this.demoDataService = demoDataService;
        this.userAuthService = userAuthService;
        this.userVideoInteractionService = userVideoInteractionService;
        this.videoCatalogService = videoCatalogService;
    }

    @GetMapping("/me")
    public ApiResponse<Map<String, Object>> me() {
        return ApiResponse.ok(demoDataService.currentUser());
    }

    @GetMapping("/{userId}/profile")
    public ApiResponse<Map<String, Object>> profile(
            @PathVariable String userId,
            @RequestParam(required = false) String viewerId
    ) {
        return ApiResponse.ok(userAuthService.publicProfile(userId, viewerId));
    }

    @PutMapping("/{userId}/profile")
    public ApiResponse<Map<String, Object>> updateProfile(
            @PathVariable String userId,
            @RequestBody ProfileUpdateRequest request
    ) {
        return ApiResponse.ok(userAuthService.updateProfile(
                userId,
                request.nickname(),
                request.douyinId(),
                request.bio(),
                request.location(),
                request.age(),
                request.tags(),
                request.currentPassword(),
                request.newPassword()
        ));
    }

    @GetMapping("/recommended")
    public ApiResponse<List<Map<String, Object>>> recommendedUsers() {
        return ApiResponse.ok(demoDataService.recommendedUsers());
    }

    @GetMapping("/{userId}/library")
    public ApiResponse<Map<String, Object>> library(@PathVariable String userId) {
        return ApiResponse.ok(userVideoInteractionService.library(userId));
    }

    @DeleteMapping("/{userId}/history")
    public ApiResponse<Map<String, Object>> clearHistory(@PathVariable String userId) {
        userVideoInteractionService.clearWatchHistory(userId);
        return ApiResponse.ok(DemoDataService.mapOf("userId", userId, "cleared", true));
    }

    @GetMapping("/{userId}/works")
    public ApiResponse<List<Map<String, Object>>> works(@PathVariable String userId) {
        return ApiResponse.ok(videoCatalogService.worksForUser(userId));
    }

    public record ProfileUpdateRequest(
            String nickname,
            String douyinId,
            String bio,
            String location,
            String age,
            List<String> tags,
            String currentPassword,
            String newPassword
    ) {
    }
}
