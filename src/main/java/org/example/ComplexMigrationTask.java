package org.example;

import reactor.core.publisher.Mono;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 复杂多节点迁移任务
 */
public class ComplexMigrationTask {
    private final ClusterManager clusterManager;
    private final String sourcePoolId;
    private final String targetPoolId;
    private final String requestId;
    private final MigrationStrategy strategy;

    // 迁移统计
    private final AtomicInteger successCount = new AtomicInteger(0);
    private final AtomicInteger failureCount = new AtomicInteger(0);
    private final AtomicLong totalBytesMigrated = new AtomicLong(0);

    public ComplexMigrationTask(ClusterManager clusterManager, String sourcePoolId,
                                String targetPoolId, String requestId, MigrationStrategy strategy) {
        this.clusterManager = clusterManager;
        this.sourcePoolId = sourcePoolId;
        this.targetPoolId = targetPoolId;
        this.requestId = requestId;
        this.strategy = strategy;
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
                StorageNode sourceNode = findSourceNode(metadata.getObjectKey());
                if (sourceNode == null) {
                    sink.error(new RuntimeException("无法找到源节点: " + metadata.getObjectKey()));
                    return;
                }

                // 2. 选择目标节点
                StorageNode targetNode = clusterManager.selectNodeForMigration(
                        metadata.getObjectKey(), targetPoolId);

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
    private StorageNode findSourceNode(String objectKey) {
        // 在实际实现中，这里会查询元数据服务来找到对象所在的节点
        List<StorageNode> nodes = clusterManager.getHealthyNodes();
        for (StorageNode node : nodes) {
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
                                                     StorageNode sourceNode,
                                                     StorageNode targetNode) {
        return Mono.create(sink -> {
            try {
                // 1. 从源节点读取数据
                StoragePool sourcePool = sourceNode.getPool(sourcePoolId);
                byte[] data = sourcePool.readObject(metadata.getObjectKey());

                // 2. 写入目标节点
                StoragePool targetPool = targetNode.getPool(targetPoolId);
                boolean success = targetPool.writeObject(
                        generateTargetKey(metadata.getObjectKey()), data);

                if (success) {
                    // 3. 更新元数据
                    updateObjectMetadata(metadata, targetNode);

                    // 4. 清理源数据（可选）
                    if (strategy.shouldCleanupSource()) {
                        cleanupSourceData(metadata.getObjectKey(), sourceNode);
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
     * 更新对象元数据
     */
    private void updateObjectMetadata(ObjectMetadata metadata, StorageNode targetNode) {
        metadata.setStorageLocation(targetNode.getNodeId());
        metadata.setMigrationTimestamp(System.currentTimeMillis());
        metadata.setTargetPoolId(targetPoolId);
    }

    /**
     * 清理源数据
     */
    private void cleanupSourceData(String objectKey, StorageNode sourceNode) {
        try {
            StoragePool sourcePool = sourceNode.getPool(sourcePoolId);
            // 这里应该调用删除方法，但为了演示简化处理
            System.out.println("清理源数据: " + objectKey + " from " + sourceNode.getNodeId());
        } catch (Exception e) {
            System.err.println("清理源数据失败: " + objectKey);
        }
    }

    /**
     * 生成目标对象键
     */
    private String generateTargetKey(String sourceKey) {
        return targetPoolId + "/" + sourceKey + "_" + requestId;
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
        return result;
    }
}

