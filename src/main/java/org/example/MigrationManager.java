package org.example;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 迁移管理器
 * 负责批量迁移任务的调度和管理
 */
public class MigrationManager {

    private final StoragePool sourcePool;
    private final StoragePool targetPool;
    private final int maxConcurrency;

    public MigrationManager(StoragePool sourcePool, StoragePool targetPool, int maxConcurrency) {
        this.sourcePool = sourcePool;
        this.targetPool = targetPool;
        this.maxConcurrency = maxConcurrency;
    }

    /**
     * 批量迁移对象
     */
    public Mono<MigrationResult> migrateObjects(List<ObjectMetadata> objects) {
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failureCount = new AtomicInteger(0);

        return Flux.fromIterable(objects)
                .flatMap(object -> {
                    String requestId = generateRequestId();
                    SimpleMigrationTask task = new SimpleMigrationTask(sourcePool, targetPool, requestId);

                    return task.migrateObject(object)
                            .map(success -> {
                                if (success) {
                                    successCount.incrementAndGet();
                                } else {
                                    failureCount.incrementAndGet();
                                }
                                return success;
                            })
                            .onErrorReturn(false);
                }, maxConcurrency) // 控制并发数
                .publishOn(Schedulers.boundedElastic()) // 使用弹性线程池
                .collectList()
                .map(results -> {
                    MigrationResult result = new MigrationResult();
                    result.setTotalCount(objects.size());
                    result.setSuccessCount(successCount.get());
                    result.setFailureCount(failureCount.get());
                    return result;
                });
    }

    /**
     * 生成请求ID
     */
    private String generateRequestId() {
        return "req_" + System.currentTimeMillis() + "_" + Thread.currentThread().getId();
    }
}


