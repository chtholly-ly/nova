package com.example.shortvideo.controller;

import com.example.shortvideo.common.ApiResponse;
import com.example.shortvideo.service.DemoDataService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/live")
public class LiveController {

    @GetMapping("/rooms")
    public ApiResponse<List<Map<String, Object>>> rooms() {
        return ApiResponse.ok(List.of(
                DemoDataService.mapOf("id", "live-1", "title", "算法工程师夜谈", "anchor", "Flink 实验室", "onlineUsers", 18234, "danmaku", true),
                DemoDataService.mapOf("id", "live-2", "title", "城市音乐现场", "anchor", "夜航船", "onlineUsers", 9845, "danmaku", true)
        ));
    }
}
