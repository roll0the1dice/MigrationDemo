package org.example;

import lombok.Data;

import java.util.Map;

/**
 * 映射统计信息
 */
@Data
public class MappingStatistics {
    private String requestId;
    private int totalMappings;
    private Map<String, String> mappings;

    @Override
    public String toString() {
        return String.format("MappingStatistics{requestId='%s', totalMappings=%d, mappings=%s}",
                requestId, totalMappings, mappings);
    }
}