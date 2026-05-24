package com.example.shortvideo.controller;

import com.example.shortvideo.common.ApiResponse;
import com.example.shortvideo.service.DemoDataService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/recommendations")
public class RecommendationController {

    private final DemoDataService demoDataService;

    public RecommendationController(DemoDataService demoDataService) {
        this.demoDataService = demoDataService;
    }

    @GetMapping("/personalized")
    public ApiResponse<List<Map<String, Object>>> personalized(@RequestParam(defaultValue = "u10001") String userId) {
        return ApiResponse.ok(demoDataService.feed("personalized", userId));
    }

    @GetMapping("/hot")
    public ApiResponse<List<Map<String, Object>>> hot() {
        return ApiResponse.ok(demoDataService.hotVideos());
    }

    @GetMapping("/tags")
    public ApiResponse<List<Map<String, Object>>> tags() {
        return ApiResponse.ok(demoDataService.categories());
    }
}
