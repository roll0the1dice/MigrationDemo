package org.example;

import lombok.AllArgsConstructor;
import lombok.Data;

/**
 * 迁移策略
 */
@Data
@AllArgsConstructor
public class MigrationStrategy {
    private final int concurrency;
    private final boolean cleanupSource;
    private final boolean validateData;
    private final int retryCount;

    public boolean shouldCleanupSource() {
        return cleanupSource;
    }
}