package com.example.shortvideo.controller;

import com.example.shortvideo.common.ApiResponse;
import com.example.shortvideo.service.DemoDataService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/ads")
public class AdController {

    private final DemoDataService demoDataService;

    public AdController(DemoDataService demoDataService) {
        this.demoDataService = demoDataService;
    }

    @GetMapping("/slots/{slot}")
    public ApiResponse<Map<String, Object>> slot(@PathVariable String slot) {
        return ApiResponse.ok(demoDataService.adForSlot(slot));
    }
}
