package com.example.shortvideo.service;

import com.example.shortvideo.storage.MinioStorageService;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.DependsOn;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

@Service
@DependsOn("databaseSchemaService")
public class LocalMediaSeedService {

    private static final Logger log = LoggerFactory.getLogger(LocalMediaSeedService.class);

    private static final Map<String, MediaMeta> METADATA = Map.ofEntries(
            Map.entry("v1001", new MediaMeta("City night run 12km", "sports", 294_483, 1280, 720)),
            Map.entry("v1002", new MediaMeta("Realtime recommendation pipeline in three minutes", "tech", 96_617, 1280, 720)),
            Map.entry("v1003", new MediaMeta("Weekend livehouse clip", "music", 75_833, 720, 1280)),
            Map.entry("v1004", new MediaMeta("Slow motion pour-over coffee", "life", 121_583, 1280, 720)),
            Map.entry("v1005", new MediaMeta("Morning mist over West Lake", "travel", 90_033, 1280, 720)),
            Map.entry("v1006", new MediaMeta("Local demo video v1006", "sports", 71_707, 1440, 720)),
            Map.entry("v1007", new MediaMeta("Local demo video v1007", "tech", 99_950, 720, 1280)),
            Map.entry("v1008", new MediaMeta("Local demo video v1008", "music", 63_367, 720, 1280)),
            Map.entry("v1009", new MediaMeta("Local demo video v1009", "life", 123_750, 1280, 720)),
            Map.entry("v1010", new MediaMeta("Local demo video v1010", "travel", 275_392, 720, 1280)),
            Map.entry("v1011", new MediaMeta("Local demo video v1011", "life", 119_867, 1280, 720))
    );

    private final MinioStorageService minioStorageService;
    private final VideoCatalogService videoCatalogService;
    private final String configuredMediaPath;

    public LocalMediaSeedService(
            MinioStorageService minioStorageService,
            VideoCatalogService videoCatalogService,
            @Value("${app.minio.seed-media-path:}") String configuredMediaPath
    ) {
        this.minioStorageService = minioStorageService;
        this.videoCatalogService = videoCatalogService;
        this.configuredMediaPath = configuredMediaPath;
    }

    @PostConstruct
    public void syncLocalMedia() {
        Optional<Path> mediaDirectory = resolveMediaDirectory();
        if (mediaDirectory.isEmpty()) {
            log.warn("Local media directory was not found; skip MinIO media synchronization.");
            return;
        }

        Path root = mediaDirectory.get();
        try (Stream<Path> stream = Files.list(root)) {
            List<Path> videoFiles = stream
                    .filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().toLowerCase().endsWith(".mp4"))
                    .sorted(Comparator.comparing(path -> path.getFileName().toString()))
                    .toList();

            for (Path videoFile : videoFiles) {
                syncVideo(root, videoFile);
            }
            log.info("Local media synchronization finished: {} video file(s) from {}", videoFiles.size(), root.toAbsolutePath());
        } catch (Exception exception) {
            log.warn("Local media synchronization failed: {}", exception.getMessage(), exception);
        }
    }

    private void syncVideo(Path mediaRoot, Path videoFile) {
        String fileName = videoFile.getFileName().toString();
        String videoCode = fileName.substring(0, fileName.lastIndexOf('.'));
        MediaMeta meta = METADATA.getOrDefault(videoCode, MediaMeta.fallback(videoCode));
        String videoObjectName = "videos/" + videoCode + ".mp4";
        String coverObjectName = findCover(mediaRoot, videoCode)
                .map(path -> "covers/" + videoCode + ".jpg")
                .orElse(null);

        try {
            boolean uploadedVideo = minioStorageService.uploadLocalFileIfChanged(videoFile, videoObjectName, "video/mp4");
            if (coverObjectName != null) {
                Path coverFile = mediaRoot.resolve("covers").resolve(videoCode + ".jpg");
                minioStorageService.uploadLocalFileIfChanged(coverFile, coverObjectName, "image/jpeg");
            }
            videoCatalogService.upsertLocalMediaVideo(
                    videoCode,
                    meta.title(),
                    meta.category(),
                    videoObjectName,
                    coverObjectName,
                    meta.durationMs(),
                    meta.width(),
                    meta.height());
            log.info("Synchronized {} to MinIO object {}{}", videoCode, videoObjectName, uploadedVideo ? "" : " (unchanged)");
        } catch (Exception exception) {
            log.warn("Failed to synchronize local video {}: {}", videoCode, exception.getMessage(), exception);
        }
    }

    private Optional<Path> findCover(Path mediaRoot, String videoCode) {
        Path coverFile = mediaRoot.resolve("covers").resolve(videoCode + ".jpg");
        return Files.isRegularFile(coverFile) ? Optional.of(coverFile) : Optional.empty();
    }

    private Optional<Path> resolveMediaDirectory() {
        List<Path> candidates = Stream.of(
                        configuredPath(),
                        Optional.of(Path.of("..", "\u89c6\u9891")),
                        Optional.of(Path.of("\u89c6\u9891")))
                .flatMap(Optional::stream)
                .map(path -> path.toAbsolutePath().normalize())
                .distinct()
                .toList();

        return candidates.stream()
                .filter(Files::isDirectory)
                .findFirst();
    }

    private Optional<Path> configuredPath() {
        if (!StringUtils.hasText(configuredMediaPath)) {
            return Optional.empty();
        }
        return Optional.of(Path.of(configuredMediaPath.trim()));
    }

    private record MediaMeta(String title, String category, long durationMs, int width, int height) {
        static MediaMeta fallback(String videoCode) {
            return new MediaMeta("Local demo video " + videoCode, "life", 0, 0, 0);
        }
    }
}
