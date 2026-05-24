package com.example.shortvideo.storage;

import com.example.shortvideo.config.MinioProperties;
import io.minio.BucketExistsArgs;
import io.minio.GetPresignedObjectUrlArgs;
import io.minio.MakeBucketArgs;
import io.minio.MinioClient;
import io.minio.PutObjectArgs;
import io.minio.StatObjectArgs;
import io.minio.StatObjectResponse;
import io.minio.http.Method;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
public class MinioStorageService {

    private final MinioClient minioClient;
    private final MinioProperties properties;

    public MinioStorageService(MinioClient minioClient, MinioProperties properties) {
        this.minioClient = minioClient;
        this.properties = properties;
    }

    public String mediaUrl(String objectName) {
        if (properties.isUsePresignedUrl()) {
            return presignedUrl(objectName);
        }
        return trimSlash(properties.getPublicEndpoint()) + "/" + properties.getBucket() + "/" + objectName;
    }

    public String uploadVideo(MultipartFile file) {
        String extension = extensionOf(file.getOriginalFilename(), ".mp4");
        String objectName = "videos/uploads/" + LocalDate.now() + "/" + UUID.randomUUID() + extension;
        upload(file, objectName);
        return objectName;
    }

    public String uploadAvatar(MultipartFile file, String userId) {
        String objectName = "avatars/" + userId + ".jpg";
        upload(file, objectName);
        return objectName;
    }

    public boolean uploadLocalFileIfChanged(Path file, String objectName, String contentType) {
        try {
            ensureBucket();
            long size = Files.size(file);
            if (objectHasSize(objectName, size)) {
                return false;
            }
            try (InputStream inputStream = Files.newInputStream(file)) {
                minioClient.putObject(PutObjectArgs.builder()
                        .bucket(properties.getBucket())
                        .object(objectName)
                        .stream(inputStream, size, -1)
                        .contentType(contentType == null ? "application/octet-stream" : contentType)
                        .build());
            }
            return true;
        } catch (Exception exception) {
            throw new IllegalStateException("MinIO local file upload failed for " + objectName, exception);
        }
    }

    private void upload(MultipartFile file, String objectName) {
        try {
            ensureBucket();
            minioClient.putObject(PutObjectArgs.builder()
                    .bucket(properties.getBucket())
                    .object(objectName)
                    .stream(file.getInputStream(), file.getSize(), -1)
                    .contentType(contentTypeOf(file, objectName))
                    .build());
        } catch (Exception exception) {
            throw new IllegalStateException("MinIO 上传失败，请确认服务已启动并且账号密码正确", exception);
        }
    }

    private String contentTypeOf(MultipartFile file, String objectName) {
        String contentType = file.getContentType();
        if (contentType != null && !contentType.isBlank() && !"application/octet-stream".equalsIgnoreCase(contentType)) {
            return contentType;
        }
        String lowerName = objectName == null ? "" : objectName.toLowerCase();
        if (lowerName.endsWith(".flv")) {
            return "video/x-flv";
        }
        if (lowerName.endsWith(".mp4")) {
            return "video/mp4";
        }
        if (lowerName.endsWith(".mov")) {
            return "video/quicktime";
        }
        if (lowerName.endsWith(".webm")) {
            return "video/webm";
        }
        return "application/octet-stream";
    }

    private void ensureBucket() throws Exception {
        boolean exists = minioClient.bucketExists(BucketExistsArgs.builder()
                .bucket(properties.getBucket())
                .build());
        if (!exists) {
            minioClient.makeBucket(MakeBucketArgs.builder()
                    .bucket(properties.getBucket())
                    .build());
        }
    }

    private boolean objectHasSize(String objectName, long expectedSize) {
        try {
            StatObjectResponse response = minioClient.statObject(StatObjectArgs.builder()
                    .bucket(properties.getBucket())
                    .object(objectName)
                    .build());
            return response.size() == expectedSize;
        } catch (Exception exception) {
            return false;
        }
    }

    private String presignedUrl(String objectName) {
        try {
            return minioClient.getPresignedObjectUrl(GetPresignedObjectUrlArgs.builder()
                    .method(Method.GET)
                    .bucket(properties.getBucket())
                    .object(objectName)
                    .expiry(7, TimeUnit.DAYS)
                    .build());
        } catch (Exception exception) {
            return trimSlash(properties.getPublicEndpoint()) + "/" + properties.getBucket() + "/" + objectName;
        }
    }

    private String extensionOf(String filename, String fallback) {
        if (filename == null || !filename.contains(".")) {
            return fallback;
        }
        return filename.substring(filename.lastIndexOf(".")).toLowerCase();
    }

    private String trimSlash(String value) {
        return value.endsWith("/") ? value.substring(0, value.length() - 1) : value;
    }
}
