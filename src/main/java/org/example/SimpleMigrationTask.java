package org.example;

import reactor.core.publisher.Mono;
import reactor.core.publisher.UnicastProcessor;
import reactor.util.concurrent.Queues;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 简化的数据迁移任务
 * 演示核心的迁移逻辑：源池 → 目标池的数据迁移
 */
public class SimpleMigrationTask {

    private final StoragePool sourcePool;
    private final StoragePool targetPool;
    private final String requestId;

    // 全局迁移流量控制
    public static final long MAX_MIGRATION_SIZE = 5 * 1024 * 1024L; // 5GB
    public static final AtomicLong TOTAL_MIGRATION_SIZE = new AtomicLong(0);

    public SimpleMigrationTask(StoragePool sourcePool, StoragePool targetPool, String requestId) {
        this.sourcePool = sourcePool;
        this.targetPool = targetPool;
        this.requestId = requestId;
    }

    /**
     * 迁移对象的核心方法
     */
    public Mono<Boolean> migrateObject(ObjectMetadata metadata) {
        return Mono.just(metadata)
                .flatMap(this::checkMigrationNeeded)
                .flatMap(meta -> performDataMigration(meta)
                    .flatMap(result -> updateMetadata(meta, result)))
                .doOnSuccess(success -> {
                    if (success) {
                        System.out.println("迁移成功: " + metadata.getObjectKey());
                    }
                })
                .doOnError(error -> {
                    System.err.println("迁移失败: " + metadata.getObjectKey() + ", 错误: " + error.getMessage());
                });
    }

    /**
     * 检查是否需要迁移
     */
    private Mono<ObjectMetadata> checkMigrationNeeded(ObjectMetadata metadata) {
        // 检查对象是否已删除
        if (metadata.isDeleted()) {
            return Mono.error(new RuntimeException("对象已删除，无需迁移"));
        }

        // 检查是否已在目标池
        if (targetPool.contains(metadata.getObjectKey())) {
            return Mono.error(new RuntimeException("对象已在目标池，无需迁移"));
        }

        // 检查迁移流量限制
        long objectSize = metadata.getSize() / 1024; // KB
        long currentSize = TOTAL_MIGRATION_SIZE.addAndGet(objectSize);

        if (currentSize > MAX_MIGRATION_SIZE) {
            TOTAL_MIGRATION_SIZE.addAndGet(-objectSize);
            return Mono.error(new RuntimeException("迁移流量超限，请稍后重试"));
        }

        return Mono.just(metadata);
    }

    /**
     * 执行数据迁移
     */
    private Mono<Boolean> performDataMigration(ObjectMetadata metadata) {
        return Mono.create(sink -> {
            try {
                // 1. 从源池读取数据
                byte[] sourceData = sourcePool.readObject(metadata.getObjectKey());

                // 2. 写入目标池
                boolean success = targetPool.writeObject(
                        generateTargetKey(metadata.getObjectKey()),
                        sourceData
                );

                if (success) {
                    sink.success(true);
                } else {
                    sink.error(new RuntimeException("写入目标池失败"));
                }

            } catch (Exception e) {
                sink.error(e);
            }
        });
    }

    /**
     * 更新元数据
     */
    private Mono<Boolean> updateMetadata(ObjectMetadata metadata, Boolean migrationResult) {
        return Mono.create(sink -> {
            try {
                if (migrationResult) {
                    metadata.setStorageLocation(targetPool.getPoolId());
                    metadata.setMigrationTimestamp(System.currentTimeMillis());
                    boolean success = updateObjectMetadata(metadata);
                    sink.success(success);
                } else {
                    sink.success(false);
                }
            } catch (Exception e) {
                sink.error(e);
            }
        });
    }

    /**
     * 生成目标对象键
     */
    private String generateTargetKey(String sourceKey) {
        return targetPool.getPoolId() + "/" + sourceKey + "_" + requestId;
    }

    /**
     * 更新对象元数据（模拟）
     */
    private boolean updateObjectMetadata(ObjectMetadata metadata) {
        // 实际实现中这里会更新数据库或元数据存储
        return true;
    }
}
