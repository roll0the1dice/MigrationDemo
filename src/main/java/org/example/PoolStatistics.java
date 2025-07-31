package org.example;

import lombok.Data;

import java.util.Map;

/**
 * 存储池统计信息
 */
@Data
public class PoolStatistics {
    private String poolId;
    private String poolType;
    private int objectCount;
    private Map<String, Integer> nodeDistribution;

    @Override
    public String toString() {
        return String.format("PoolStatistics{poolId='%s', poolType='%s', objectCount=%d, nodeDistribution=%s}",
                poolId, poolType, objectCount, nodeDistribution);
    }
}
