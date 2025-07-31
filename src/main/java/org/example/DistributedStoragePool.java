package org.example;


import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CompletableFuture;

/**
 * 修复后的分布式存储池
 */
public class DistributedStoragePool implements StoragePool {
    private final String poolId;
    private final String poolType;
    private final ClusterManager clusterManager;
    private final Map<String, StorageNodeAdapter> objectNodeMapping;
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
    public String getPoolType() {
        return poolType;
    }

    @Override
    public boolean deleteObject(String objectKey) throws Exception {
        StorageNodeAdapter node = getNodeForObject(objectKey);
        if (node == null) {
            throw new Exception("无法找到对象所在节点: " + objectKey);
        }

        StoragePool physicalPool = node.getPool(poolId);
        if (physicalPool == null) {
            throw new Exception("节点上没有找到存储池: " + poolId);
        }

        // 删除物理存储池中的对象
        boolean success = physicalPool.deleteObject(objectKey);

        if (success) {
            // 删除成功后，从映射中移除
            objectNodeMapping.remove(objectKey);
            System.out.println("分布式池删除对象成功: " + objectKey + " from " + node.getNodeId());
        }

        return success;
    }

    @Override
    public byte[] readObject(String objectKey) throws Exception {
        StorageNodeAdapter node = getNodeForObject(objectKey);
        if (node == null) {
            throw new Exception("无法找到对象所在节点: " + objectKey);
        }

        StoragePool physicalPool = node.getPool(poolId);
        if (physicalPool == null) {
            throw new Exception("节点上没有找到存储池: " + poolId);
        }

        return physicalPool.readObject(objectKey);
    }

    @Override
    public boolean writeObject(String objectKey, byte[] data) {
        try {
            // 选择目标节点
            StorageNodeAdapter targetNode = clusterManager.selectNodeForMigration(objectKey, poolId, null);

            // 获取节点上的物理存储池
            StoragePool physicalPool = targetNode.getPool(poolId);
            if (physicalPool == null) {
                throw new Exception("目标节点上没有存储池: " + poolId);
            }

            // 写入物理存储池
            boolean success = physicalPool.writeObject(objectKey, data);

            if (success) {
                // 更新对象映射关系
                objectNodeMapping.put(objectKey, targetNode);
                System.out.println("分布式池映射更新: " + objectKey + " -> " + targetNode.getNodeId());
                
                // 执行多副本复制
                executeReplication(objectKey, data, targetNode);
            }

            return success;
        } catch (Exception e) {
            e.printStackTrace();
            return false;
        }
    }
    
    /**
     * 执行多副本复制
     */
    private void executeReplication(String objectKey, byte[] data, StorageNodeAdapter primaryNode) {
        try {
            // 使用复制策略进行多副本复制
            CompletableFuture<ReplicationStrategy.ReplicationResult> replicationFuture = 
                replicationStrategy.replicate(objectKey, data, primaryNode, clusterManager, poolId);
            
            replicationFuture.thenAccept(result -> {
                if (result.isSuccess()) {
                    System.out.println("✓ 多副本复制成功: " + objectKey + 
                                     " (成功副本: " + result.getSuccessfulReplicas() + "/" + result.getTotalReplicas() + 
                                     ", 耗时: " + result.getReplicationTime() + "ms)");
                } else {
                    System.err.println("✗ 多副本复制失败: " + objectKey + 
                                     " (成功副本: " + result.getSuccessfulReplicas() + "/" + result.getTotalReplicas() + 
                                     ", 失败节点: " + result.getFailedNodes() + ")");
                }
            }).exceptionally(throwable -> {
                System.err.println("✗ 多副本复制异常: " + objectKey + ", 错误: " + throwable.getMessage());
                return null;
            });
        } catch (Exception e) {
            System.err.println("✗ 启动多副本复制失败: " + objectKey + ", 错误: " + e.getMessage());
        }
    }

    @Override
    public boolean contains(String objectKey) {
        boolean contains = objectNodeMapping.containsKey(objectKey);
        System.out.println("检查对象存在: " + objectKey + " -> " + contains);
        return contains;
    }

    private StorageNodeAdapter getNodeForObject(String objectKey) {
        return objectNodeMapping.get(objectKey);
    }

    /**
     * 获取对象分配的节点
     */
    public StorageNodeAdapter getObjectNodeMapping(String objectKey) {
        return objectNodeMapping.get(objectKey);
    }

    public void setObjectNodeMapping(String objectKey, StorageNodeAdapter node) {
        objectNodeMapping.put(objectKey, node);
        System.out.println("（元数据->节点）映射: " + objectKey + " -> " + node.getNodeId());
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
        for (StorageNodeAdapter node : objectNodeMapping.values()) {
            String nodeId = node.getNodeId();
            nodeDistribution.put(nodeId, nodeDistribution.getOrDefault(nodeId, 0) + 1);
        }
        stats.setNodeDistribution(nodeDistribution);

        return stats;
    }

    /**
     * 获取所有映射的对象
     */
    public Set<String> getAllObjectKeys() {
        return new HashSet<>(objectNodeMapping.keySet());
    }

    /**
     * 调试：打印所有映射关系
     */
    public void printAllMappings() {
        System.out.println("=== 分布式池 " + poolId + " 的映射关系 ===");
        for (Map.Entry<String, StorageNodeAdapter> entry : objectNodeMapping.entrySet()) {
            System.out.println("  " + entry.getKey() + " -> " + entry.getValue().getNodeId());
        }
    }
}
