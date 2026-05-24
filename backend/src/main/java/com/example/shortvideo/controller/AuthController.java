package com.example.shortvideo.controller;

import com.example.shortvideo.common.ApiResponse;
import com.example.shortvideo.service.DemoDataService;
import com.example.shortvideo.service.EmailCodeService;
import com.example.shortvideo.service.UserAuthService;
import jakarta.validation.constraints.NotBlank;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/auth")
public class AuthController {

    private final EmailCodeService emailCodeService;
    private final UserAuthService userAuthService;

    public AuthController(EmailCodeService emailCodeService, UserAuthService userAuthService) {
        this.emailCodeService = emailCodeService;
        this.userAuthService = userAuthService;
    }

    @PostMapping("/register")
    public ApiResponse<Map<String, Object>> register(@RequestBody RegisterRequest request) {
        return ApiResponse.created(userAuthService.register(request.account(), request.password(), request.nickname()));
    }

    @PostMapping("/login")
    public ApiResponse<Map<String, Object>> login(@RequestBody LoginRequest request) {
        return ApiResponse.ok(userAuthService.login(request.account(), request.password()));
    }

    @PostMapping("/code/send")
    public ApiResponse<Map<String, Object>> sendCode(@RequestBody CodeSendRequest request) {
        userAuthService.requireAccountExists(request.account());
        emailCodeService.sendCode(request.account());
        return ApiResponse.ok(DemoDataService.mapOf(
                "account", request.account(),
                "expiresIn", 300
        ));
    }

    @PostMapping("/code/login")
    public ApiResponse<Map<String, Object>> codeLogin(@RequestBody CodeLoginRequest request) {
        if (!emailCodeService.verify(request.account(), request.code())) {
            throw new IllegalArgumentException("Verification code is invalid or expired");
        }
        return ApiResponse.ok(userAuthService.codeLogin(request.account()));
    }

    public record RegisterRequest(@NotBlank String account, @NotBlank String password, @NotBlank String nickname) {
    }

    public record LoginRequest(@NotBlank String account, @NotBlank String password) {
    }

    public record CodeSendRequest(@NotBlank String account) {
    }

    public record CodeLoginRequest(@NotBlank String account, @NotBlank String code) {
    }
}
