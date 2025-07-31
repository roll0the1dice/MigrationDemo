package org.example;

import lombok.Data;

import java.util.Map;

/**
 * 扩展的迁移结果
 */
@Data
public class MigrationResult {
    private int totalCount;
    private int successCount;
    private int failureCount;
    private long totalBytesMigrated;
    private String requestId;
    private Map<String, String> keyMappings; // 新增：Key映射关系

    @Override
    public String toString() {
        return String.format("MigrationResult{totalCount=%d, successCount=%d, failureCount=%d, " +
                        "totalBytesMigrated=%d, requestId='%s', keyMappings=%s}",
                totalCount, successCount, failureCount, totalBytesMigrated, requestId, keyMappings);
    }
}