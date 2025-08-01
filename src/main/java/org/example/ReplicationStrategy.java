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
        private final List<String> replicaNodeIds;
        private final Map<String, ReplicaStatus> replicaStatus;
        
        public ReplicaInfo(String objectKey, List<String> replicaNodeIds) {
            this.objectKey = objectKey;
            this.replicaNodeIds = new ArrayList<>(replicaNodeIds);
            this.replicaStatus = new ConcurrentHashMap<>();
            
            // 初始化副本状态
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
     * 执行复制操作 - 使用一致性哈希选择多个副本节点
     */
    public CompletableFuture<ReplicationResult> replicate(String objectKey, byte[] data,
                                                         ClusterManager clusterManager, String poolId) {
        long startTime = System.currentTimeMillis();
        
        return CompletableFuture.supplyAsync(() -> {
            try {
                // 1. 获取所有健康节点
                List<StorageNodeAdapter> allHealthyNodes = clusterManager.getHealthyNodes();
                
                if (allHealthyNodes.isEmpty()) {
                    System.err.println("错误: 没有可用的健康节点进行复制");
                    return new ReplicationResult(false, 0, 0, new ArrayList<>(), 
                                               System.currentTimeMillis() - startTime);
                }
                
                // 2. 使用一致性哈希选择多个副本节点
                LoadBalancer loadBalancer = clusterManager.getLoadBalancer();
                List<StorageNodeAdapter> replicaNodes = loadBalancer.selectMultipleNodes(
                    allHealthyNodes, objectKey, poolId, replicationFactor);
                
                if (replicaNodes.isEmpty()) {
                    System.err.println("错误: 无法选择副本节点");
                    return new ReplicationResult(false, 0, 0, new ArrayList<>(), 
                                               System.currentTimeMillis() - startTime);
                }
                
                System.out.println("一致性哈希选择的副本节点: " + replicaNodes.stream()
                    .map(StorageNodeAdapter::getNodeId)
                    .collect(Collectors.joining(", ")));
                
                // 3. 创建副本信息 - 所有节点都是副本
                List<String> replicaNodeIds = replicaNodes.stream()
                    .map(StorageNodeAdapter::getNodeId)
                    .collect(Collectors.toList());
                ReplicaInfo replicaInfo = new ReplicaInfo(objectKey, replicaNodeIds);
                replicaInfoMap.put(objectKey, replicaInfo);
                
                // 4. 执行复制 - 所有副本同时写入
                List<CompletableFuture<Boolean>> replicationFutures = new ArrayList<>();
                
                for (StorageNodeAdapter replicaNode : replicaNodes) {
                    replicationFutures.add(writeToNode(replicaNode, objectKey, data, poolId));
                }
                
                // 5. 等待复制完成
                CompletableFuture<Void> allReplications = CompletableFuture.allOf(
                    replicationFutures.toArray(new CompletableFuture[0])
                );
                
                // 6. 收集结果
                List<Boolean> results = replicationFutures.stream()
                    .map(CompletableFuture::join)
                    .collect(Collectors.toList());
                
                // 7. 计算成功数量
                int successfulReplicas = (int) results.stream().filter(Boolean::booleanValue).count();
                int totalReplicas = results.size();

                // 8. 检查一致性要求
                boolean success = checkConsistency(successfulReplicas, totalReplicas, writeConsistencyLevel);
                
                // 9. 更新副本状态
                updateReplicaStatus(replicaInfo, results, replicaNodes);
                
                long replicationTime = System.currentTimeMillis() - startTime;
                
                // 10. 收集失败的节点
                List<String> failedNodes = new ArrayList<>();
                for (int i = 0; i < results.size(); i++) {
                    if (!results.get(i)) {
                        failedNodes.add(replicaNodes.get(i).getNodeId());
                    }
                }
                
                System.out.println("复制完成 - 成功: " + success + 
                                 ", 成功副本数: " + successfulReplicas + "/" + totalReplicas +
                                 ", 耗时: " + replicationTime + "ms");
                
                return new ReplicationResult(success, successfulReplicas, totalReplicas, 
                                           failedNodes, replicationTime);
                
            } catch (Exception e) {
                System.err.println("复制过程中发生异常: " + e.getMessage());
                e.printStackTrace();
                return new ReplicationResult(false, 0, 0, new ArrayList<>(), 
                                           System.currentTimeMillis() - startTime);
            }
        });
    }
    
    /**
     * 写入到指定节点
     */
    private CompletableFuture<Boolean> writeToNode(StorageNodeAdapter node, String objectKey, 
                                                  byte[] data, String poolId) {
        try {
            String targetKey = objectKey + "_replica_" + node.getNodeId();
            
            // 使用StorageNodeAdapter的writeObjectAsync方法
            return node.writeObjectAsync(node.getNodeId(), poolId, targetKey, data)
                .thenApply(success -> {
                    if (success) {
                        System.out.println("✓ 复制成功: " + targetKey + " -> " + node.getNodeId());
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
                                   List<StorageNodeAdapter> replicaNodes) {
        // 更新副本状态
        for (int i = 0; i < replicaNodes.size(); i++) {
            StorageNodeAdapter replicaNode = replicaNodes.get(i);
            ReplicaStatus status = results.get(i) ? ReplicaStatus.ACTIVE : ReplicaStatus.FAILED;
            replicaInfo.updateReplicaStatus(replicaNode.getNodeId(), status);
        }
    }
    
    /**
     * 选择读取副本 - 根据读取一致性级别选择副本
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
        
        if (availableNodes.isEmpty()) {
            return Collections.emptyList();
        }
        
        // 根据读取一致性级别选择副本数量
        int requiredReplicas;
        switch (readConsistencyLevel) {
            case ONE:
                requiredReplicas = 1;
                break;
            case QUORUM:
                requiredReplicas = (availableNodes.size() / 2) + 1;
                break;
            case ALL:
                requiredReplicas = availableNodes.size();
                break;
            default:
                requiredReplicas = 1;
        }
        
        // 随机选择指定数量的副本
        Collections.shuffle(availableNodes);
        return availableNodes.subList(0, Math.min(requiredReplicas, availableNodes.size()));
    }
    
    /**
     * 修复副本 - 从任意活跃副本修复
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
        
        // 随机选择一个活跃副本作为源
        Collections.shuffle(activeReplicas);
        StorageNodeAdapter sourceNode = activeReplicas.get(0);
        
        System.out.println("从副本 " + sourceNode.getNodeId() + " 修复副本 " + failedNode.getNodeId());
        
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
