package org.example;

import lombok.Data;
import reactor.core.publisher.Mono;

import java.util.List;

/**
 * 迁移任务
 */
@Data
public class MigrationJob {
    private final String jobId;
    private final FixedComplexMigrationTask task;
    private final List<ObjectMetadata> objects;
    private MigrationJobStatus status;
    private MigrationResult result;

    public MigrationJob(String jobId, FixedComplexMigrationTask task, List<ObjectMetadata> objects) {
        this.jobId = jobId;
        this.task = task;
        this.objects = objects;
        this.status = MigrationJobStatus.PENDING;
    }

    public Mono<MigrationResult> execute() {
        status = MigrationJobStatus.RUNNING;

        return task.migrateObjects(objects)
                .doOnSuccess(this::setResult)
                .doOnSuccess(r -> status = MigrationJobStatus.COMPLETED)
                .doOnError(e -> status = MigrationJobStatus.FAILED);
    }

    public Mono<Boolean> cancel() {
        if (status == MigrationJobStatus.RUNNING) {
            status = MigrationJobStatus.CANCELLED;
            return Mono.just(true);
        }
        return Mono.just(false);
    }
}
