package org.example;

import reactor.core.publisher.Mono;
import java.util.*;

/**
 * 复杂迁移管理器
 */
public class ComplexMigrationManager {
    private final ClusterManager clusterManager;
    private final Map<String, MigrationJob> activeJobs;
    private final MigrationScheduler scheduler;

    public ComplexMigrationManager(ClusterManager clusterManager) {
        this.clusterManager = clusterManager;
        this.activeJobs = new HashMap<>();
        this.scheduler = new MigrationScheduler();
    }

    /**
     * 创建迁移任务
     */
    public MigrationJob createMigrationJob(String jobId, String sourcePoolId,
                                           String targetPoolId, List<ObjectMetadata> objects) {
        MigrationStrategy strategy = new MigrationStrategy(5, true, true, 3);
        FixedComplexMigrationTask task = new FixedComplexMigrationTask(
                clusterManager, sourcePoolId, targetPoolId, jobId, strategy, null);

        MigrationJob job = new MigrationJob(jobId, task, objects);
        activeJobs.put(jobId, job);

        return job;
    }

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






