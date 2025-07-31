package org.example;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 分布式存储池
 */
public class DistributedStoragePool implements StoragePool {
    private final String poolId;
    private final String poolType;
    private final ClusterManager clusterManager;
    private final Map<String, StorageNode> objectNodeMapping; // 对象到节点的映射
    private final ReplicationStrategy replicationStrategy;

    public DistributedStoragePool(String poolId, ClusterManager clusterManager) {
        this.poolId = poolId;
        this.poolType = "DISTRIBUTED";
        this.clusterManager = clusterManager;
        this.objectNodeMapping = new ConcurrentHashMap<>();
        this.replicationStrategy = new ReplicationStrategy();
    }

    @Override
    public String getPoolId() {
        return poolId;
    }

    @Override
    public byte[] readObject(String objectKey) throws Exception {
        StorageNode node = getNodeForObject(objectKey);
        if (node == null) {
            throw new Exception("无法找到对象所在节点: " + objectKey);
        }

        StoragePool pool = node.getPool(poolId);
        if (pool == null) {
            throw new Exception("节点上没有找到存储池: " + poolId);
        }

        return pool.readObject(objectKey);
    }

    @Override
    public boolean writeObject(String objectKey, byte[] data) {
        try {
            // 选择目标节点
            StorageNode targetNode = clusterManager.selectNodeForMigration(objectKey, poolId);

            // 写入主节点
            StoragePool pool = targetNode.getPool(poolId);
            boolean success = pool.writeObject(objectKey, data);

            if (success) {
                // 更新对象映射
                objectNodeMapping.put(objectKey, targetNode);

                // 执行复制策略
                replicationStrategy.replicate(objectKey, data, targetNode, clusterManager, poolId);
            }

            return success;
        } catch (Exception e) {
            e.printStackTrace();
            return false;
        }
    }

    @Override
    public boolean contains(String objectKey) {
        return objectNodeMapping.containsKey(objectKey);
    }

    @Override
    public String getPoolType() {
        return this.poolType;
    }

    @Override
    public boolean deleteObject(String objectKey) throws Exception {
        return false;
    }

    private StorageNode getNodeForObject(String objectKey) {
        return objectNodeMapping.get(objectKey);
    }

    public void setObjectNodeMapping(String objectKey, StorageNode node) {
        objectNodeMapping.put(objectKey, node);
    }

    /**
     * 获取池的统计信息
     */
    public PoolStatistics getStatistics() {
        PoolStatistics stats = new PoolStatistics();
        stats.setPoolId(poolId);
        stats.setPoolType(poolType);
        stats.setObjectCount(objectNodeMapping.size());

        // 统计各节点上的对象分布
        Map<String, Integer> nodeDistribution = new HashMap<>();
        for (StorageNode node : objectNodeMapping.values()) {
            String nodeId = node.getNodeId();
            nodeDistribution.put(nodeId, nodeDistribution.getOrDefault(nodeId, 0) + 1);
        }
        stats.setNodeDistribution(nodeDistribution);

        return stats;
    }
}

