package com.example.shortvideo.service;

import com.example.shortvideo.storage.MinioStorageService;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;

@Service
public class ElasticsearchVideoSearchService {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;
    private final MinioStorageService minioStorageService;
    private final HttpClient httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(2))
            .build();

    @Value("${app.elasticsearch.enabled:true}")
    private boolean enabled;

    @Value("${app.elasticsearch.endpoint:http://127.0.0.1:9200}")
    private String endpoint;

    @Value("${app.elasticsearch.index:nova_videos}")
    private String indexName;

    @Value("${app.elasticsearch.username:}")
    private String username;

    @Value("${app.elasticsearch.password:}")
    private String password;

    public ElasticsearchVideoSearchService(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper, MinioStorageService minioStorageService) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
        this.minioStorageService = minioStorageService;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void syncPublishedVideos() {
        if (!enabled) {
            return;
        }
        try {
            ensureIndex();
            jdbcTemplate.query("""
                    SELECT video.video_code, video.title, video.description, video.category, video.tags,
                           video.video_object_name, video.cover_object_name, video.views_count, video.likes_count,
                           video.comments_count, video.shares_count, video.visible_status,
                           video.author_user_code, COALESCE(author.nickname, video.author_user_code, 'nova') AS author,
                           COALESCE(author.avatar_object_name, CONCAT('avatars/', COALESCE(video.author_user_code, 'u10001'), '.jpg')) AS author_avatar
                    FROM videos video
                    LEFT JOIN users author ON author.user_code = video.author_user_code
                    WHERE video.status = 'PUBLISHED'
                      AND COALESCE(video.visible_status, '0') = '0'
                    """, resultSet -> {
                try {
                    indexDocument(mapSearchDocument(resultSet, 0));
                } catch (Exception ignored) {
                    // Keep syncing the rest of the rows even if one ES write fails.
                }
            });
        } catch (Exception ignored) {
            // Search falls back to MySQL when Elasticsearch is unavailable.
        }
    }

    public void indexVideo(String videoCode) {
        if (!enabled || !StringUtils.hasText(videoCode)) {
            return;
        }
        try {
            ensureIndex();
            Map<String, Object> document = jdbcTemplate.queryForObject("""
                    SELECT video.video_code, video.title, video.description, video.category, video.tags,
                           video.video_object_name, video.cover_object_name, video.views_count, video.likes_count,
                           video.comments_count, video.shares_count, video.visible_status,
                           video.author_user_code, COALESCE(author.nickname, video.author_user_code, 'nova') AS author,
                           COALESCE(author.avatar_object_name, CONCAT('avatars/', COALESCE(video.author_user_code, 'u10001'), '.jpg')) AS author_avatar
                    FROM videos video
                    LEFT JOIN users author ON author.user_code = video.author_user_code
                    WHERE video.video_code = ?
                    """, this::mapSearchDocument, videoCode);
            if (document != null && "public".equals(document.get("visibility"))) {
                indexDocument(document);
            }
        } catch (Exception ignored) {
            // MySQL remains the source of truth if ES indexing fails.
        }
    }

    public List<Map<String, Object>> search(String keyword, String type) {
        if (!enabled) {
            return searchMysql(keyword, type);
        }
        try {
            String safeKeyword = StringUtils.hasText(keyword) ? keyword.trim() : "";
            if (!StringUtils.hasText(safeKeyword)) {
                return searchMysql(keyword, type);
            }
            Map<String, Object> body = Map.of(
                    "size", 30,
                    "query", Map.of(
                            "bool", Map.of(
                                    "must", List.of(Map.of(
                                            "multi_match", Map.of(
                                                    "query", safeKeyword,
                                                    "fields", List.of("title^4", "description^2", "category^2", "tags^2", "author"),
                                                    "type", "best_fields",
                                                    "fuzziness", "AUTO"
                                            )
                                    )),
                                    "filter", List.of(Map.of("term", Map.of("visibility", "public")))
                            )
                    )
            );
            HttpResponse<String> response = send("POST", "/" + indexName + "/_search", objectMapper.writeValueAsString(body));
            if (response.statusCode() >= 300) {
                return searchMysql(keyword, type);
            }
            JsonNode hits = objectMapper.readTree(response.body()).path("hits").path("hits");
            List<Map<String, Object>> results = objectMapper.convertValue(hits, new TypeReference<List<Map<String, Object>>>() {
            });
            return results.stream()
                    .map(hit -> (Map<String, Object>) hit.get("_source"))
                    .toList();
        } catch (Exception exception) {
            return searchMysql(keyword, type);
        }
    }

    private List<Map<String, Object>> searchMysql(String keyword, String type) {
        String safeKeyword = "%" + (StringUtils.hasText(keyword) ? keyword.trim() : "") + "%";
        return jdbcTemplate.query("""
                SELECT video.video_code, video.title, video.description, video.category, video.tags,
                       video.video_object_name, video.cover_object_name, video.views_count, video.likes_count,
                       video.comments_count, video.shares_count, video.visible_status,
                       video.author_user_code, COALESCE(author.nickname, video.author_user_code, 'nova') AS author,
                       COALESCE(author.avatar_object_name, CONCAT('avatars/', COALESCE(video.author_user_code, 'u10001'), '.jpg')) AS author_avatar
                FROM videos video
                LEFT JOIN users author ON author.user_code = video.author_user_code
                WHERE video.status = 'PUBLISHED'
                  AND COALESCE(video.visible_status, '0') = '0'
                  AND (video.title LIKE ? OR video.description LIKE ? OR video.category LIKE ? OR video.tag LIKE ? OR author.nickname LIKE ?)
                ORDER BY video.created_at DESC, video.id DESC
                LIMIT 30
                """, this::mapSearchDocument, safeKeyword, safeKeyword, safeKeyword, safeKeyword, safeKeyword);
    }

    private void ensureIndex() throws Exception {
        HttpResponse<String> exists = send("HEAD", "/" + indexName, "");
        if (exists.statusCode() == 200) {
            return;
        }
        String mapping = """
                {
                  "mappings": {
                    "properties": {
                      "id": {"type": "keyword"},
                      "title": {"type": "text", "analyzer": "standard"},
                      "description": {"type": "text", "analyzer": "standard"},
                      "category": {"type": "keyword"},
                      "tags": {"type": "keyword"},
                      "videoUrl": {"type": "keyword", "index": false},
                      "coverUrl": {"type": "keyword", "index": false},
                      "author": {"type": "text"},
                      "authorId": {"type": "keyword"},
                      "visibility": {"type": "keyword"}
                    }
                  }
                }
                """;
        send("PUT", "/" + indexName, mapping);
    }

    private void indexDocument(Map<String, Object> document) throws Exception {
        send("PUT", "/" + indexName + "/_doc/" + document.get("id"), objectMapper.writeValueAsString(document));
    }

    private Map<String, Object> mapSearchDocument(ResultSet resultSet, int rowNumber) throws SQLException {
        String videoCode = resultSet.getString("video_code");
        String videoObjectName = valueOrDefault(resultSet.getString("video_object_name"), "videos/" + videoCode + ".mp4");
        String coverObjectName = resultSet.getString("cover_object_name");
        return DemoDataService.mapOf(
                "id", videoCode,
                "title", valueOrDefault(resultSet.getString("title"), "Untitled video"),
                "description", valueOrDefault(resultSet.getString("description"), ""),
                "category", valueOrDefault(resultSet.getString("category"), "life"),
                "tags", parseTags(resultSet.getString("tags")),
                "videoUrl", minioStorageService.mediaUrl(videoObjectName),
                "coverUrl", StringUtils.hasText(coverObjectName) ? minioStorageService.mediaUrl(coverObjectName) : "",
                "authorId", valueOrDefault(resultSet.getString("author_user_code"), "u10001"),
                "author", valueOrDefault(resultSet.getString("author"), "nova"),
                "authorAvatar", minioStorageService.mediaUrl(valueOrDefault(resultSet.getString("author_avatar"), "avatars/u10001.jpg")),
                "reason", valueOrDefault(resultSet.getString("description"), "Published from nova."),
                "views", resultSet.getLong("views_count"),
                "likes", resultSet.getLong("likes_count"),
                "comments", resultSet.getLong("comments_count"),
                "shares", resultSet.getLong("shares_count"),
                "visibility", "1".equals(resultSet.getString("visible_status")) ? "private" : "public",
                "collected", false,
                "live", false
        );
    }

    private HttpResponse<String> send(String method, String path, String body) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(endpoint.replaceAll("/+$", "") + path))
                .timeout(Duration.ofSeconds(5));
        if (StringUtils.hasText(username)) {
            String token = Base64.getEncoder().encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
            builder.header("Authorization", "Basic " + token);
        }
        if ("HEAD".equals(method)) {
            builder.method("HEAD", HttpRequest.BodyPublishers.noBody());
        } else {
            builder.header("Content-Type", "application/json");
            builder.method(method, StringUtils.hasText(body) ? HttpRequest.BodyPublishers.ofString(body) : HttpRequest.BodyPublishers.noBody());
        }
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private List<String> parseTags(String rawJson) {
        try {
            return objectMapper.readValue(rawJson == null ? "[]" : rawJson, new TypeReference<>() {
            });
        } catch (JsonProcessingException exception) {
            return List.of();
        }
    }

    private String valueOrDefault(String value, String fallback) {
        return StringUtils.hasText(value) ? value : fallback;
    }
}
