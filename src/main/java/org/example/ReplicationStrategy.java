package org.example;

import lombok.Getter;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * 多副本策略实现
 * 支持同步/异步复制、一致性级别、故障恢复等功能
 */
public class ReplicationStrategy {
    
    /**
     * 复制因子 - 总副本数（包括主副本）
     */
    private final int replicationFactor;

    /**
     * 写入一致性级别
     */
    private final ConsistencyLevel writeConsistencyLevel;
    
    /**
     * 读取一致性级别
     */
    private final ConsistencyLevel readConsistencyLevel;
    
    /**
     * 是否启用异步复制
     */
    private final boolean asyncReplication;
    
    /**
     * 副本选择策略
     */
    private final ReplicaSelectionStrategy replicaSelectionStrategy;
    
    /**
     * 副本状态跟踪
     */
    private final Map<String, ReplicaInfo> replicaInfoMap;
    
    /**
     * 一致性级别枚举
     */
    public enum ConsistencyLevel {
        ONE,        // 只需要一个副本确认
        QUORUM,     // 需要多数副本确认
        ALL         // 需要所有副本确认
    }
    
    /**
     * 副本选择策略枚举
     */
    public enum ReplicaSelectionStrategy {
        RANDOM,     // 随机选择
        ROUND_ROBIN, // 轮询选择
        LOAD_BASED,  // 基于负载选择
        GEOGRAPHIC   // 基于地理位置选择
    }
    
    /**
     * 副本信息
     */
    public static class ReplicaInfo {
        // Getters
        @Getter
        private final String objectKey;
        @Getter
        private final String primaryNodeId;
        private final List<String> replicaNodeIds;
        private final long creationTime;
        private final Map<String, ReplicaStatus> replicaStatus;
        
        public ReplicaInfo(String objectKey, String primaryNodeId, List<String> replicaNodeIds) {
            this.objectKey = objectKey;
            this.primaryNodeId = primaryNodeId;
            this.replicaNodeIds = new ArrayList<>(replicaNodeIds);
            this.creationTime = System.currentTimeMillis();
            this.replicaStatus = new ConcurrentHashMap<>();
            
            // 初始化副本状态
            this.replicaStatus.put(primaryNodeId, ReplicaStatus.ACTIVE);
            for (String replicaNodeId : replicaNodeIds) {
                this.replicaStatus.put(replicaNodeId, ReplicaStatus.ACTIVE);
            }
        }

        public List<String> getReplicaNodeIds() { return new ArrayList<>(replicaNodeIds); }

        public Map<String, ReplicaStatus> getReplicaStatus() { return new HashMap<>(replicaStatus); }
        
        public void updateReplicaStatus(String nodeId, ReplicaStatus status) {
            replicaStatus.put(nodeId, status);
        }
        
        public List<String> getActiveReplicas() {
            return replicaStatus.entrySet().stream()
                .filter(entry -> entry.getValue() == ReplicaStatus.ACTIVE)
                .map(Map.Entry::getKey)
                .collect(Collectors.toList());
        }
        
        public int getActiveReplicaCount() {
            return (int) replicaStatus.values().stream()
                .filter(status -> status == ReplicaStatus.ACTIVE)
                .count();
        }
    }
    
    /**
     * 副本状态枚举
     */
    public enum ReplicaStatus {
        ACTIVE,     // 活跃状态
        SYNCING,    // 同步中
        FAILED,     // 失败状态
        REPAIRING   // 修复中
    }
    
    /**
     * 复制结果
     */
    public static class ReplicationResult {
        // Getters
        @Getter
        private final boolean success;
        @Getter
        private final int successfulReplicas;
        @Getter
        private final int totalReplicas;
        private final List<String> failedNodes;
        @Getter
        private final long replicationTime;
        
        public ReplicationResult(boolean success, int successfulReplicas, int totalReplicas, 
                               List<String> failedNodes, long replicationTime) {
            this.success = success;
            this.successfulReplicas = successfulReplicas;
            this.totalReplicas = totalReplicas;
            this.failedNodes = new ArrayList<>(failedNodes);
            this.replicationTime = replicationTime;
        }

        public List<String> getFailedNodes() { return new ArrayList<>(failedNodes); }

        @Override
        public String toString() {
            return String.format("ReplicationResult{success=%s, successfulReplicas=%d/%d, " +
                               "failedNodes=%s, replicationTime=%dms}",
                               success, successfulReplicas, totalReplicas, failedNodes, replicationTime);
        }
    }
    
    /**
     * 默认构造函数
     */
    public ReplicationStrategy() {
        this(3, ConsistencyLevel.QUORUM, ConsistencyLevel.QUORUM, true, ReplicaSelectionStrategy.LOAD_BASED);
    }
    
    /**
     * 完整构造函数
     */
    public ReplicationStrategy(int replicationFactor, ConsistencyLevel writeConsistencyLevel,
                              ConsistencyLevel readConsistencyLevel, boolean asyncReplication,
                              ReplicaSelectionStrategy replicaSelectionStrategy) {
        this.replicationFactor = replicationFactor;
        this.writeConsistencyLevel = writeConsistencyLevel;
        this.readConsistencyLevel = readConsistencyLevel;
        this.asyncReplication = asyncReplication;
        this.replicaSelectionStrategy = replicaSelectionStrategy;
        this.replicaInfoMap = new ConcurrentHashMap<>();
    }
    
    /**
     * 执行复制操作
     */
    public CompletableFuture<ReplicationResult> replicate(String objectKey, byte[] data,
                                                         StorageNodeAdapter primaryNode,
                          ClusterManager clusterManager, String poolId) {
        long startTime = System.currentTimeMillis();
        
        return CompletableFuture.supplyAsync(() -> {
            try {
                // 1. 获取所有健康节点
                List<StorageNodeAdapter> allHealthyNodes = clusterManager.getHealthyNodes();
//                System.out.println("可用健康节点: " + allHealthyNodes.stream()
//                    .map(StorageNodeAdapter::getNodeId)
//                    .collect(Collectors.joining(", ")));
                
                // 2. 选择副本节点（排除主节点）
                List<StorageNodeAdapter> replicaNodes = new ArrayList<>();
                List<StorageNodeAdapter> availableNodes = allHealthyNodes.stream()
                    .filter(node -> !node.getNodeId().equals(primaryNode.getNodeId()))
                    .collect(Collectors.toList());
                
//                System.out.println("可用副本节点: " + availableNodes.stream()
//                    .map(StorageNodeAdapter::getNodeId)
//                    .collect(Collectors.joining(", ")));
                
                // 3. 选择指定数量的副本节点
                List<StorageNodeAdapter> excludedNodes = new ArrayList<>();
                excludedNodes.add(primaryNode);
                int replicaCount = Math.min(replicationFactor - 1, availableNodes.size() - 1);
                for (int i = 0; i < replicaCount; i++) {
                    StorageNodeAdapter node = clusterManager.selectNodeForMigration(
                            objectKey + "_replica_" + i, poolId, excludedNodes);
                    
                    // 检查返回的节点是否为null
                    if (node != null && !excludedNodes.contains(node)) {
                        excludedNodes.add(node);
                        replicaNodes.add(node);
                    } else {
                        System.err.println("警告: selectNodeForMigration返回null，跳过此副本");
                        // 如果返回null，从可用节点中选择一个作为备选
                        for (int j = i; j != i - 1; j++) {
                            j = (j + 1) % availableNodes.size();
                            StorageNodeAdapter fallbackNode = availableNodes.get(j);
                            if (fallbackNode != null && !excludedNodes.contains(fallbackNode)) {
                                excludedNodes.add(fallbackNode);
                                replicaNodes.add(fallbackNode);
                                System.out.println("使用备选节点: " + fallbackNode.getNodeId());
                                break;
                            }
                        }
                    }
                }
                
                System.out.println("选择的副本节点: " + replicaNodes.stream()
                    .map(StorageNodeAdapter::getNodeId)
                    .collect(Collectors.joining(", ")));
                
                // 4. 创建副本信息
                List<String> replicaNodeIds = replicaNodes.stream()
                    .map(StorageNodeAdapter::getNodeId)
                    .collect(Collectors.toList());
                ReplicaInfo replicaInfo = new ReplicaInfo(objectKey, primaryNode.getNodeId(), replicaNodeIds);
                replicaInfoMap.put(objectKey, replicaInfo);
                
                // 5. 执行复制
                List<CompletableFuture<Boolean>> replicationFutures = new ArrayList<>();
                
                // 主副本写入
                replicationFutures.add(writeToNode(primaryNode, objectKey, data, poolId, true));

                // 副本写入
                for (StorageNodeAdapter replicaNode : replicaNodes) {
                    replicationFutures.add(writeToNode(replicaNode, objectKey, data, poolId, false));
                }
                
                // 6. 等待复制完成
                CompletableFuture<Void> allReplications = CompletableFuture.allOf(
                    replicationFutures.toArray(new CompletableFuture[0])
                );
                
                // 7. 收集结果
                List<Boolean> results = replicationFutures.stream()
                    .map(CompletableFuture::join)
                    .collect(Collectors.toList());
                
                // 8. 计算成功数量
                int successfulReplicas = (int) results.stream().filter(Boolean::booleanValue).count();
                int totalReplicas = results.size();

                // 9. 检查一致性要求
                boolean success = checkConsistency(successfulReplicas, totalReplicas, writeConsistencyLevel);
                
                // 10. 更新副本状态
                updateReplicaStatus(replicaInfo, results, replicaNodes, primaryNode);
                
                long replicationTime = System.currentTimeMillis() - startTime;
                
                // 11. 收集失败的节点
                List<String> failedNodes = new ArrayList<>();
                if (!results.get(0)) { // 主副本失败
                    failedNodes.add(primaryNode.getNodeId());
                }
                for (int i = 0; i < replicaNodes.size(); i++) {
                    if (!results.get(i + 1)) {
                        failedNodes.add(replicaNodes.get(i).getNodeId());
                    }
                }
                
                return new ReplicationResult(success, successfulReplicas, totalReplicas, failedNodes, replicationTime);
                
            } catch (Exception e) {
                System.err.println("复制操作失败: " + objectKey + ", 错误: " + e.getMessage());
                e.printStackTrace();
                long replicationTime = System.currentTimeMillis() - startTime;
                return new ReplicationResult(false, 0, replicationFactor, 
                                           Arrays.asList(primaryNode.getNodeId()), replicationTime);
            }
        });
    }
    
    /**
     * 写入到指定节点
     */
    private CompletableFuture<Boolean> writeToNode(StorageNodeAdapter node, String objectKey, 
                                                  byte[] data, String poolId, boolean isPrimary) {
        try {
            String targetKey = isPrimary ? objectKey : objectKey + "_replica_" + node.getNodeId();
            
            // 使用StorageNodeAdapter的writeObjectAsync方法
            return node.writeObjectAsync(node.getNodeId(), poolId, targetKey, data)
                .thenApply(success -> {
                    if (success) {
                        System.out.println("✓ 复制成功: " + targetKey + " -> " + node.getNodeId() + 
                                         (isPrimary ? " (主副本)" : " (副本)"));
                    } else {
                        System.err.println("✗ 复制失败: " + targetKey + " -> " + node.getNodeId());
                    }
                    return success;
                })
                .exceptionally(throwable -> {
                    System.err.println("✗ 复制异常: " + node.getNodeId() + ", 错误: " + throwable.getMessage());
                    return false;
                });
        } catch (Exception e) {
            System.err.println("✗ 启动复制失败: " + node.getNodeId() + ", 错误: " + e.getMessage());
            return CompletableFuture.completedFuture(false);
        }
    }
    
    /**
     * 检查一致性要求
     */
    private boolean checkConsistency(int successfulReplicas, int totalReplicas, ConsistencyLevel level) {
        switch (level) {
            case ONE:
                return successfulReplicas >= 1;
            case QUORUM:
                return successfulReplicas >= (totalReplicas / 2) + 1;
            case ALL:
                return successfulReplicas == totalReplicas;
            default:
                return successfulReplicas >= 1;
        }
    }
    
    /**
     * 更新副本状态
     */
    private void updateReplicaStatus(ReplicaInfo replicaInfo, List<Boolean> results, 
                                   List<StorageNodeAdapter> replicaNodes, StorageNodeAdapter primaryNode) {
        // 更新主副本状态
        replicaInfo.updateReplicaStatus(primaryNode.getNodeId(), 
            results.get(0) ? ReplicaStatus.ACTIVE : ReplicaStatus.FAILED);
        
        // 更新副本状态
        for (int i = 0; i < replicaNodes.size(); i++) {
            StorageNodeAdapter replicaNode = replicaNodes.get(i);
            ReplicaStatus status = results.get(i + 1) ? ReplicaStatus.ACTIVE : ReplicaStatus.FAILED;
            replicaInfo.updateReplicaStatus(replicaNode.getNodeId(), status);
        }
    }
    
    /**
     * 读取时选择副本
     */
    public List<StorageNodeAdapter> selectReadReplicas(String objectKey, ClusterManager clusterManager) {
        ReplicaInfo replicaInfo = replicaInfoMap.get(objectKey);
        if (replicaInfo == null) {
            return Collections.emptyList();
        }
        
        List<String> activeReplicas = replicaInfo.getActiveReplicas();
        List<StorageNodeAdapter> availableNodes = new ArrayList<>();
        
        for (String nodeId : activeReplicas) {
            StorageNodeAdapter node = clusterManager.getNode(nodeId);
            if (node != null && node.isHealthy()) {
                availableNodes.add(node);
            }
        }
        
        return availableNodes;
    }
    
    /**
     * 修复副本
     */
    public CompletableFuture<Boolean> repairReplica(String objectKey, StorageNodeAdapter failedNode,
                                                   ClusterManager clusterManager, String poolId) {
        ReplicaInfo replicaInfo = replicaInfoMap.get(objectKey);
        if (replicaInfo == null) {
            return CompletableFuture.completedFuture(false);
        }
        
        // 找到活跃的副本作为源
        List<StorageNodeAdapter> activeReplicas = selectReadReplicas(objectKey, clusterManager);
        if (activeReplicas.isEmpty()) {
            return CompletableFuture.completedFuture(false);
        }
        
        StorageNodeAdapter sourceNode = activeReplicas.get(0);
        
        // 使用StorageNodeAdapter的异步方法进行修复
        return sourceNode.readObjectAsync(sourceNode.getNodeId(), poolId, objectKey)
            .thenCompose(data -> {
                String targetKey = objectKey + "_replica_" + failedNode.getNodeId();
                return failedNode.writeObjectAsync(failedNode.getNodeId(), poolId, targetKey, data);
            })
            .thenApply(success -> {
                if (success) {
                    replicaInfo.updateReplicaStatus(failedNode.getNodeId(), ReplicaStatus.ACTIVE);
                    System.out.println("✓ 副本修复成功: " + objectKey + " -> " + failedNode.getNodeId());
                } else {
                    replicaInfo.updateReplicaStatus(failedNode.getNodeId(), ReplicaStatus.FAILED);
                    System.err.println("✗ 副本修复失败: " + objectKey + " -> " + failedNode.getNodeId());
                }
                return success;
            })
            .exceptionally(throwable -> {
                System.err.println("✗ 副本修复异常: " + objectKey + " -> " + failedNode.getNodeId() + 
                                 ", 错误: " + throwable.getMessage());
                replicaInfo.updateReplicaStatus(failedNode.getNodeId(), ReplicaStatus.FAILED);
                return false;
            });
    }
    
    /**
     * 获取副本信息
     */
    public ReplicaInfo getReplicaInfo(String objectKey) {
        return replicaInfoMap.get(objectKey);
    }
    
    /**
     * 获取所有副本信息
     */
    public Map<String, ReplicaInfo> getAllReplicaInfo() {
        return new HashMap<>(replicaInfoMap);
    }
    
    /**
     * 删除副本信息
     */
    public void removeReplicaInfo(String objectKey) {
        replicaInfoMap.remove(objectKey);
    }
    
    /**
     * 获取复制统计信息
     */
    public ReplicationStatistics getStatistics() {
        ReplicationStatistics stats = new ReplicationStatistics();
        stats.setTotalObjects(replicaInfoMap.size());
        stats.setReplicationFactor(replicationFactor);
        stats.setWriteConsistencyLevel(writeConsistencyLevel);
        stats.setReadConsistencyLevel(readConsistencyLevel);
        
        // 计算活跃副本统计
        int totalReplicas = 0;
        int activeReplicas = 0;
        for (ReplicaInfo info : replicaInfoMap.values()) {
            totalReplicas += info.getReplicaStatus().size();
            activeReplicas += info.getActiveReplicaCount();
        }
        
        stats.setTotalReplicas(totalReplicas);
        stats.setActiveReplicas(activeReplicas);
        stats.setReplicaHealthRate((double) activeReplicas / totalReplicas);
        
        return stats;
    }
    
    /**
     * 复制统计信息
     */
    public static class ReplicationStatistics {
        private int totalObjects;
        private int replicationFactor;
        private ConsistencyLevel writeConsistencyLevel;
        private ConsistencyLevel readConsistencyLevel;
        private int totalReplicas;
        private int activeReplicas;
        private double replicaHealthRate;
        
        // Getters and Setters
        public int getTotalObjects() { return totalObjects; }
        public void setTotalObjects(int totalObjects) { this.totalObjects = totalObjects; }
        
        public int getReplicationFactor() { return replicationFactor; }
        public void setReplicationFactor(int replicationFactor) { this.replicationFactor = replicationFactor; }
        
        public ConsistencyLevel getWriteConsistencyLevel() { return writeConsistencyLevel; }
        public void setWriteConsistencyLevel(ConsistencyLevel writeConsistencyLevel) { this.writeConsistencyLevel = writeConsistencyLevel; }
        
        public ConsistencyLevel getReadConsistencyLevel() { return readConsistencyLevel; }
        public void setReadConsistencyLevel(ConsistencyLevel readConsistencyLevel) { this.readConsistencyLevel = readConsistencyLevel; }
        
        public int getTotalReplicas() { return totalReplicas; }
        public void setTotalReplicas(int totalReplicas) { this.totalReplicas = totalReplicas; }
        
        public int getActiveReplicas() { return activeReplicas; }
        public void setActiveReplicas(int activeReplicas) { this.activeReplicas = activeReplicas; }
        
        public double getReplicaHealthRate() { return replicaHealthRate; }
        public void setReplicaHealthRate(double replicaHealthRate) { this.replicaHealthRate = replicaHealthRate; }
        
        @Override
        public String toString() {
            return String.format("ReplicationStatistics{totalObjects=%d, replicationFactor=%d, " +
                               "writeConsistency=%s, readConsistency=%s, activeReplicas=%d/%d, healthRate=%.2f%%}",
                               totalObjects, replicationFactor, writeConsistencyLevel, readConsistencyLevel,
                               activeReplicas, totalReplicas, replicaHealthRate * 100);
        }
    }
}
