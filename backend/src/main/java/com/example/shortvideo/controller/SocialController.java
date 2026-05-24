package com.example.shortvideo.controller;

import com.example.shortvideo.common.ApiResponse;
import com.example.shortvideo.service.DirectMessageService;
import com.example.shortvideo.service.UserFollowService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/social")
public class SocialController {

    private final UserFollowService userFollowService;
    private final DirectMessageService directMessageService;

    public SocialController(UserFollowService userFollowService, DirectMessageService directMessageService) {
        this.userFollowService = userFollowService;
        this.directMessageService = directMessageService;
    }

    @PostMapping("/follow/{userId}")
    public ApiResponse<Map<String, Object>> follow(
            @PathVariable String userId,
            @RequestParam String followerId
    ) {
        return ApiResponse.ok(userFollowService.toggleFollow(followerId, userId));
    }

    @GetMapping("/messages")
    public ApiResponse<List<Map<String, Object>>> conversations(@RequestParam String userId) {
        return ApiResponse.ok(directMessageService.conversations(userId));
    }

    @GetMapping("/messages/{userId}")
    public ApiResponse<List<Map<String, Object>>> messageThread(
            @PathVariable String userId,
            @RequestParam String viewerId
    ) {
        return ApiResponse.ok(directMessageService.thread(viewerId, userId));
    }

    @PostMapping("/messages/{userId}")
    public ApiResponse<Map<String, Object>> privateMessage(
            @PathVariable String userId,
            @RequestParam String senderId,
            @RequestBody MessageRequest request
    ) {
        return ApiResponse.created(directMessageService.send(senderId, userId, request.content()));
    }

    public record MessageRequest(String content) {
    }
}
