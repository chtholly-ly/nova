package com.example.shortvideo.controller;

import com.example.shortvideo.common.ApiResponse;
import com.example.shortvideo.service.DemoDataService;
import com.example.shortvideo.service.DeepSeekAiService;
import com.example.shortvideo.service.ElasticsearchVideoSearchService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/search")
public class SearchController {

    private final DemoDataService demoDataService;
    private final DeepSeekAiService deepSeekAiService;
    private final ElasticsearchVideoSearchService elasticsearchVideoSearchService;

    public SearchController(
            DemoDataService demoDataService,
            DeepSeekAiService deepSeekAiService,
            ElasticsearchVideoSearchService elasticsearchVideoSearchService
    ) {
        this.demoDataService = demoDataService;
        this.deepSeekAiService = deepSeekAiService;
        this.elasticsearchVideoSearchService = elasticsearchVideoSearchService;
    }

    @GetMapping
    public ApiResponse<List<Map<String, Object>>> search(
            @RequestParam(defaultValue = "推荐") String keyword,
            @RequestParam(defaultValue = "all") String type
    ) {
        return ApiResponse.ok(elasticsearchVideoSearchService.search(keyword, type));
    }

    @GetMapping("/ai")
    public ApiResponse<Map<String, Object>> aiSearch(@RequestParam String question) {
        return aiSearch(Map.of("question", question));
    }

    @PostMapping("/ai")
    public ApiResponse<Map<String, Object>> aiSearch(@RequestBody Map<String, String> request) {
        String question = request.getOrDefault("question", "推荐");
        return ApiResponse.ok(DemoDataService.mapOf(
                "question", question,
                "intent", "content_discovery",
                "answer", deepSeekAiService.answer(question)
        ));
    }
}
