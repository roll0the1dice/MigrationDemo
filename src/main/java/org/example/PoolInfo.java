package org.example;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 存储池信息
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class PoolInfo {
    private String poolId;
    private String poolType;
    private int objectCount;

    @Override
    public String toString() {
        return String.format("PoolInfo{poolId='%s', poolType='%s', objectCount=%d}",
                poolId, poolType, objectCount);
    }
}