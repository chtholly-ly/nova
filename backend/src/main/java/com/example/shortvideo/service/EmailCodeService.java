package com.example.shortvideo.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Service;

import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class EmailCodeService {

    private static final String KEY_PREFIX = "auth:email-code:";
    private static final Duration CODE_TTL = Duration.ofMinutes(5);

    private final JavaMailSender mailSender;
    private final StringRedisTemplate redisTemplate;
    private final SecureRandom random = new SecureRandom();
    private final Map<String, LocalCode> localCodes = new ConcurrentHashMap<>();

    @Value("${spring.mail.username}")
    private String fromAddress;

    public EmailCodeService(JavaMailSender mailSender, StringRedisTemplate redisTemplate) {
        this.mailSender = mailSender;
        this.redisTemplate = redisTemplate;
    }

    public void sendCode(String email) {
        String normalized = normalizeEmail(email);
        String code = String.format("%06d", random.nextInt(1_000_000));
        saveCode(normalized, code);

        SimpleMailMessage message = new SimpleMailMessage();
        message.setFrom(fromAddress);
        message.setTo(normalized);
        message.setSubject("短视频推荐系统登录验证码");
        message.setText("你的登录验证码是：" + code + "，5 分钟内有效。如非本人操作，请忽略本邮件。");
        mailSender.send(message);
    }

    public boolean verify(String email, String code) {
        String normalized = normalizeEmail(email);
        String expected = loadCode(normalized);
        if (expected == null || !expected.equals(code)) {
            return false;
        }
        deleteCode(normalized);
        return true;
    }

    private void saveCode(String email, String code) {
        try {
            redisTemplate.opsForValue().set(redisKey(email), code, CODE_TTL);
        } catch (Exception ignored) {
            localCodes.put(email, new LocalCode(code, Instant.now().plus(CODE_TTL)));
        }
    }

    private String loadCode(String email) {
        try {
            return redisTemplate.opsForValue().get(redisKey(email));
        } catch (Exception ignored) {
            LocalCode localCode = localCodes.get(email);
            if (localCode == null || localCode.expiresAt().isBefore(Instant.now())) {
                localCodes.remove(email);
                return null;
            }
            return localCode.code();
        }
    }

    private void deleteCode(String email) {
        try {
            redisTemplate.delete(redisKey(email));
        } catch (Exception ignored) {
            localCodes.remove(email);
        }
    }

    private String normalizeEmail(String email) {
        String normalized = email == null ? "" : email.trim().toLowerCase(Locale.ROOT);
        if (!normalized.matches("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$")) {
            throw new IllegalArgumentException("请输入正确的邮箱地址");
        }
        return normalized;
    }

    private String redisKey(String email) {
        return KEY_PREFIX + email;
    }

    private record LocalCode(String code, Instant expiresAt) {
    }
}
