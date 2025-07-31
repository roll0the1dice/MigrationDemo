package org.example;


import reactor.core.publisher.Mono;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 修复后的迁移管理器
 */
public class FixedComplexMigrationManager {
    private final ClusterManager clusterManager;
    private final Map<String, MigrationJob> activeJobs;
    private final MigrationScheduler scheduler;
    private final Map<String, FixedDistributedStoragePool> distributedPools; // 新增：管理分布式池

    public FixedComplexMigrationManager(ClusterManager clusterManager) {
        this.clusterManager = clusterManager;
        this.activeJobs = new HashMap<>();
        this.scheduler = new MigrationScheduler();
        this.distributedPools = new HashMap<>();
    }

    /**
     * 注册分布式存储池
     */
    public void registerDistributedPool(String poolId, FixedDistributedStoragePool pool) {
        distributedPools.put(poolId, pool);
        System.out.println("注册分布式池: " + poolId);
    }

    /**
     * 创建迁移任务
     */
    public MigrationJob createMigrationJob(String jobId, String sourcePoolId,
                                           String targetPoolId, List<ObjectMetadata> objects) {
        MigrationStrategy strategy = new MigrationStrategy(5, true, true, 3);
        FixedComplexMigrationTask task = new FixedComplexMigrationTask(
                clusterManager, sourcePoolId, targetPoolId, jobId, strategy, this);

        MigrationJob job = new MigrationJob(jobId, task, objects);
        activeJobs.put(jobId, job);

        return job;
    }

    /**
     * 更新分布式池映射
     */
    public void updateDistributedPoolMapping(String poolId, String objectKey, StorageNode node) {
        FixedDistributedStoragePool pool = distributedPools.get(poolId);
        if (pool != null) {
            pool.setObjectNodeMapping(objectKey, node);
            System.out.println("迁移管理器更新映射: " + poolId + " -> " + objectKey + " -> " + node.getNodeId());
        } else {
            System.err.println("未找到分布式池: " + poolId);
        }
    }

    /**
     * 获取分布式池（用于调试）
     */
    public FixedDistributedStoragePool getDistributedPool(String poolId) {
        return distributedPools.get(poolId);
    }

    // ... 其他方法保持不变 ...
    /**
     * 执行迁移任务
     */
    public Mono<MigrationResult> executeMigration(String jobId) {
        MigrationJob job = activeJobs.get(jobId);
        if (job == null) {
            return Mono.error(new RuntimeException("迁移任务不存在: " + jobId));
        }

        return job.execute()
                .doOnSuccess(result -> {
                    System.out.println("迁移任务完成: " + jobId + ", 结果: " + result);
                    activeJobs.remove(jobId);
                })
                .doOnError(error -> {
                    System.err.println("迁移任务失败: " + jobId + ", 错误: " + error.getMessage());
                });
    }

    /**
     * 获取任务状态
     */
    public MigrationJobStatus getJobStatus(String jobId) {
        MigrationJob job = activeJobs.get(jobId);
        return job != null ? job.getStatus() : null;
    }

    /**
     * 取消迁移任务
     */
    public Mono<Boolean> cancelMigration(String jobId) {
        MigrationJob job = activeJobs.get(jobId);
        if (job != null) {
            return job.cancel();
        }
        return Mono.just(false);
    }
}