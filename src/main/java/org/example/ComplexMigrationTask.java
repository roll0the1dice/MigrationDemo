package org.example;

import reactor.core.publisher.Mono;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 修复后的复杂多节点迁移任务
 */
public class ComplexMigrationTask {
    private final ClusterManager clusterManager;
    private final String sourcePoolId;
    private final String targetPoolId;
    private final String requestId;
    private final MigrationStrategy strategy;
    private final ObjectKeyMappingManager keyMappingManager; // 新增：Key映射管理器
    private final ComplexMigrationManager migrationManager; // 新增：迁移管理器引用

    // 迁移统计
    private final AtomicInteger successCount = new AtomicInteger(0);
    private final AtomicInteger failureCount = new AtomicInteger(0);
    private final AtomicLong totalBytesMigrated = new AtomicLong(0);

    public ComplexMigrationTask(ClusterManager clusterManager, String sourcePoolId,
                                String targetPoolId, String requestId, MigrationStrategy strategy,
                                ComplexMigrationManager migrationManager) {
        this.clusterManager = clusterManager;
        this.sourcePoolId = sourcePoolId;
        this.targetPoolId = targetPoolId;
        this.requestId = requestId;
        this.strategy = strategy;
        this.keyMappingManager = new ObjectKeyMappingManager(requestId); // 初始化Key映射管理器
        this.migrationManager = migrationManager;
    }

    /**
     * 执行迁移
     */
    public Mono<MigrationResult> migrateObjects(List<ObjectMetadata> objects) {
        return Flux.fromIterable(objects)
                .flatMap(this::migrateSingleObject, strategy.getConcurrency())
                .publishOn(Schedulers.boundedElastic())
                .collectList()
                .map(this::createMigrationResult);
    }

    /**
     * 迁移单个对象
     */
    private Mono<Boolean> migrateSingleObject(ObjectMetadata metadata) {
        return Mono.create(sink -> {
            try {
                // 1. 查找源节点
                StorageNodeAdapter sourceNode = findSourceNode(metadata.getObjectKey());
                if (sourceNode == null) {
                    sink.error(new RuntimeException("无法找到源节点: " + metadata.getObjectKey()));
                    return;
                }

                // 2. 选择目标节点
                StorageNodeAdapter targetNode = clusterManager.selectNodeForMigration(
                        metadata.getObjectKey(), targetPoolId, Collections.singletonList(sourceNode));

                // 3. 执行节点间迁移
                performNodeToNodeMigration(metadata, sourceNode, targetNode)
                        .subscribe(
                                success -> {
                                    if (success) {
                                        successCount.incrementAndGet();
                                        totalBytesMigrated.addAndGet(metadata.getSize());
                                    } else {
                                        failureCount.incrementAndGet();
                                    }
                                    sink.success(success);
                                },
                                error -> {
                                    failureCount.incrementAndGet();
                                    sink.error(error);
                                }
                        );

            } catch (Exception e) {
                failureCount.incrementAndGet();
                sink.error(e);
            }
        });
    }

    /**
     * 查找源节点
     */
    private StorageNodeAdapter findSourceNode(String objectKey) {
        List<StorageNodeAdapter> nodes = clusterManager.getHealthyNodes();
        for (StorageNodeAdapter node : nodes) {
            StoragePool pool = node.getPool(sourcePoolId);
            if (pool != null && pool.contains(objectKey)) {
                return node;
            }
        }
        return null;
    }

    /**
     * 执行节点间迁移
     */
    private Mono<Boolean> performNodeToNodeMigration(ObjectMetadata metadata,
                                                     StorageNodeAdapter sourceNode,
                                                     StorageNodeAdapter targetNode) {
        return Mono.create(sink -> {
            try {
                String sourceKey = metadata.getObjectKey();

                // 1. 从源节点读取数据
                StoragePool sourcePool = sourceNode.getPool(sourcePoolId);
                byte[] data = sourcePool.readObject(sourceKey);

                // 2. 生成目标key
                String targetKey = generateTargetKey(sourceKey);

                // 3. 写入目标节点
                StoragePool targetPool = targetNode.getPool(targetPoolId);
                boolean success = targetPool.writeObject(targetKey, data);

                if (success) {
                    // 4. 记录key映射关系
                    keyMappingManager.recordMapping(sourceKey, targetKey);

                    // 5. 更新分布式存储池的映射关系
                    updateDistributedPoolMapping(targetKey, targetNode);

                    // 6. 更新元数据
                    updateObjectMetadata(metadata, targetNode, targetKey);

                    // 7. 清理源数据（可选）
                    if (strategy.shouldCleanupSource()) {
                        cleanupSourceData(sourceKey, sourceNode);
                    }

                    sink.success(true);
                } else {
                    sink.success(false);
                }

            } catch (Exception e) {
                sink.error(e);
            }
        });
    }

    /**
     * 更新分布式存储池的映射关系
     */
    private void updateDistributedPoolMapping(String targetKey, StorageNodeAdapter targetNode) {
        // 实际调用迁移管理器来更新映射
        migrationManager.updateDistributedPoolMapping(targetPoolId, targetKey, targetNode);
        System.out.println("已更新分布式池映射: " + targetKey + " -> " + targetNode.getNodeId());
    }

    /**
     * 生成目标对象键
     */
    private String generateTargetKey(String sourceKey) {
        return targetPoolId + "/" + sourceKey + "_" + requestId;
    }

    /**
     * 更新对象元数据
     */
    private void updateObjectMetadata(ObjectMetadata metadata, StorageNodeAdapter targetNode, String targetKey) {
        metadata.setStorageLocation(targetNode.getNodeId());
        metadata.setMigrationTimestamp(System.currentTimeMillis());
        metadata.setTargetPoolId(targetPoolId);
        metadata.setTargetObjectKey(targetKey); // 新增：记录目标key
    }

    /**
     * 创建迁移结果
     */
    private MigrationResult createMigrationResult(List<Boolean> results) {
        MigrationResult result = new MigrationResult();
        result.setTotalCount(results.size());
        result.setSuccessCount(successCount.get());
        result.setFailureCount(failureCount.get());
        result.setTotalBytesMigrated(totalBytesMigrated.get());
        result.setRequestId(requestId);
        result.setKeyMappings(keyMappingManager.getAllMappings()); // 新增：包含key映射信息
        return result;
    }

    /**
     * 获取Key映射管理器
     */
    public ObjectKeyMappingManager getKeyMappingManager() {
        return keyMappingManager;
    }

    /**
     * 清理源数据 - 实际删除对象
     */
    private void cleanupSourceData(String objectKey, StorageNodeAdapter sourceNode) {
        try {
            StoragePool sourcePool = sourceNode.getPool(sourcePoolId);
            if (sourcePool == null) {
                System.err.println("源存储池不存在: " + sourcePoolId + " on " + sourceNode.getNodeId());
                return;
            }

            // 检查对象是否存在
            if (!sourcePool.contains(objectKey)) {
                System.err.println("源对象不存在，无法删除: " + objectKey + " from " + sourceNode.getNodeId());
                return;
            }

            // 获取对象大小用于日志
            long objectSize = 0;
            try {
                byte[] data = sourcePool.readObject(objectKey);
                objectSize = data.length;
            } catch (Exception e) {
                System.err.println("无法读取对象大小: " + objectKey);
            }

            // 实际删除对象
            boolean deleted = sourcePool.deleteObject(objectKey);

            if (deleted) {
                System.out.println("✓ 成功清理源数据: " + objectKey +
                        " from " + sourceNode.getNodeId() +
                        " (大小: " + objectSize + " 字节)");

                // 更新统计信息
                updateCleanupStatistics(objectKey, objectSize);
            } else {
                System.err.println("✗ 清理源数据失败: " + objectKey + " from " + sourceNode.getNodeId());
            }

        } catch (Exception e) {
            System.err.println("✗ 清理源数据异常: " + objectKey + " from " + sourceNode.getNodeId() +
                    ", 错误: " + e.getMessage());
        }
    }

    /**
     * 更新清理统计信息
     */
    private void updateCleanupStatistics(String objectKey, long objectSize) {
        // 这里可以添加清理统计的逻辑
        // 比如记录清理的对象数量、总大小等
        System.out.println("清理统计更新: 对象=" + objectKey + ", 大小=" + objectSize + " 字节");
    }

    /**
     * 批量清理源数据
     */
    private void batchCleanupSourceData(List<String> objectKeys, StorageNodeAdapter sourceNode) {
        System.out.println("开始批量清理源数据: " + objectKeys.size() + " 个对象 from " + sourceNode.getNodeId());

        int successCount = 0;
        int failureCount = 0;
        long totalCleanedSize = 0;

        for (String objectKey : objectKeys) {
            try {
                StoragePool sourcePool = sourceNode.getPool(sourcePoolId);
                if (sourcePool != null && sourcePool.contains(objectKey)) {
                    // 获取对象大小
                    long objectSize = 0;
                    try {
                        byte[] data = sourcePool.readObject(objectKey);
                        objectSize = data.length;
                    } catch (Exception e) {
                        // 忽略大小获取失败
                    }

                    // 删除对象
                    boolean deleted = sourcePool.deleteObject(objectKey);
                    if (deleted) {
                        successCount++;
                        totalCleanedSize += objectSize;
                        System.out.println("  ✓ 清理: " + objectKey + " (大小: " + objectSize + " 字节)");
                    } else {
                        failureCount++;
                        System.err.println("  ✗ 清理失败: " + objectKey);
                    }
                } else {
                    failureCount++;
                    System.err.println("  ✗ 对象不存在: " + objectKey);
                }
            } catch (Exception e) {
                failureCount++;
                System.err.println("  ✗ 清理异常: " + objectKey + ", 错误: " + e.getMessage());
            }
        }

        System.out.println("批量清理完成: 成功=" + successCount +
                ", 失败=" + failureCount +
                ", 总清理大小=" + totalCleanedSize + " 字节");
    }

}