package com.yizhaoqi.smartpai.config;

import io.minio.BucketExistsArgs;
import io.minio.MakeBucketArgs;
import io.minio.MinioClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;

/**
 * 启动时确保 MinIO bucket 存在，避免首次上传或知识库导入时失败。
 */
@Component
@Order(0)
public class MinioBucketInitializer implements CommandLineRunner {

    private static final Logger logger = LoggerFactory.getLogger(MinioBucketInitializer.class);

    private final MinioClient minioClient;
    private final MinioConfig minioConfig;

    public MinioBucketInitializer(MinioClient minioClient, MinioConfig minioConfig) {
        this.minioClient = minioClient;
        this.minioConfig = minioConfig;
    }

    @Override
    public void run(String... args) throws Exception {
        String bucketName = minioConfig.getBucketName();

        boolean bucketExists = minioClient.bucketExists(
                BucketExistsArgs.builder()
                        .bucket(bucketName)
                        .build()
        );

        if (bucketExists) {
            logger.info("MinIO bucket 已存在: {}", bucketName);
            return;
        }

        minioClient.makeBucket(
                MakeBucketArgs.builder()
                        .bucket(bucketName)
                        .build()
        );
        logger.info("MinIO bucket 创建成功: {}", bucketName);
    }
}
