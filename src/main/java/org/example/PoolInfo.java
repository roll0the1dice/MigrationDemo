package org.example;

/**
 * 存储池信息
 */
public class PoolInfo {
    private String poolId;
    private String poolType;
    private int objectCount;

    // Getters and Setters
    public String getPoolId() { return poolId; }
    public void setPoolId(String poolId) { this.poolId = poolId; }

    public String getPoolType() { return poolType; }
    public void setPoolType(String poolType) { this.poolType = poolType; }

    public int getObjectCount() { return objectCount; }
    public void setObjectCount(int objectCount) { this.objectCount = objectCount; }

    @Override
    public String toString() {
        return String.format("PoolInfo{poolId='%s', poolType='%s', objectCount=%d}",
                poolId, poolType, objectCount);
    }
}