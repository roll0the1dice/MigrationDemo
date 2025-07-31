package org.example;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 存储节点
 */
public class StorageNode {
    private final String nodeId;
    private final String host;
    private final int port;
    private final NodeStatus status;
    private final Map<String, StoragePool> pools; // 物理存储池映射
    private final NodeHealth health;

    public StorageNode(String nodeId, String host, int port) {
        this.nodeId = nodeId;
        this.host = host;
        this.port = port;
        this.status = NodeStatus.ONLINE;
        this.pools = new ConcurrentHashMap<>();
        this.health = new NodeHealth();
    }

    /**
     * 添加物理存储池
     */
    public void addPool(StoragePool pool) {
        pools.put(pool.getPoolId(), pool);
        System.out.println("节点 " + nodeId + " 添加存储池: " + pool.getPoolId() +
                " (类型: " + pool.getPoolType() + ")");
    }

    /**
     * 获取物理存储池
     */
    public StoragePool getPool(String poolId) {
        return pools.get(poolId);
    }

    /**
     * 检查节点是否包含指定池
     */
    public boolean hasPool(String poolId) {
        return pools.containsKey(poolId);
    }

    /**
     * 获取节点上所有池的信息
     */
    public List<PoolInfo> getPoolInfo() {
        List<PoolInfo> poolInfoList = new ArrayList<>();
        for (StoragePool pool : pools.values()) {
            PoolInfo info = new PoolInfo();
            info.setPoolId(pool.getPoolId());
            info.setPoolType(pool.getPoolType());
            info.setObjectCount(getPoolObjectCount(pool));
            poolInfoList.add(info);
        }
        return poolInfoList;
    }

    private int getPoolObjectCount(StoragePool pool) {
        if (pool instanceof MemoryStoragePool) {
            return ((MemoryStoragePool) pool).getObjectCount();
        }
        // 其他类型的池可以添加相应的统计方法
        return 0;
    }

    public boolean isHealthy() {
        return health.isHealthy();
    }

    // Getters
    public String getNodeId() { return nodeId; }
    public String getHost() { return host; }
    public int getPort() { return port; }
    public NodeStatus getStatus() { return status; }
    public Map<String, StoragePool> getPools() { return pools; }

    public enum NodeStatus {
        ONLINE, OFFLINE, MAINTENANCE, MIGRATING
    }
}

