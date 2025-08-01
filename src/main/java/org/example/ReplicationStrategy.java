package org.example;

import lombok.Getter;
import io.reactivex.processors.UnicastProcessor;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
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
     * 索引管理器
     */
    private final ChunkIndexManager indexManager;
    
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
        this.indexManager = new ChunkIndexManager();
    }
    
    /**
     * 执行复制操作 - 使用一致性哈希选择多个副本节点，支持数据分块处理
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
                
                // 4. 使用分块处理进行复制
                return replicateWithChunking(replicaNodes, objectKey, data, poolId, replicaInfo, startTime);
                
            } catch (Exception e) {
                System.err.println("复制过程中发生异常: " + e.getMessage());
                e.printStackTrace();
                return new ReplicationResult(false, 0, 0, new ArrayList<>(), 
                                           System.currentTimeMillis() - startTime);
            }
        });
    }

    /**
     * 使用分块处理进行复制
     */
    private ReplicationResult replicateWithChunking(List<StorageNodeAdapter> replicaNodes, 
                                                   String objectKey, byte[] data, String poolId,
                                                   ReplicaInfo replicaInfo, long startTime) {
        try {
            // 配置分块参数
            int k = replicaNodes.size();  // 副本数量
            int m = 0;  // 校验块数量（副本模式为0）
            int packageSize = 128 * 1024;  // 128KB 分块大小
            
            System.out.println("使用分块复制 - 副本数: " + k + ", 分块大小: " + packageSize + " bytes");
            
            // 计算总数据块数
            int totalChunks = (int) Math.ceil((double) data.length / packageSize);
            
            // 创建对象索引
            ChunkIndexManager.ObjectIndexInfo objectIndex = indexManager.createObjectIndex(objectKey, totalChunks);
            
            // 创建副本编码器
            ReplicaEncoder encoder = new ReplicaEncoder(k, m, packageSize);
            
            // 创建副本数据接收器
            List<ReplicaDataReceiver> receivers = new ArrayList<>();
            for (StorageNodeAdapter node : replicaNodes) {
                receivers.add(new ReplicaDataReceiver(node.getNodeId()));
            }
            
            // 执行分块复制过程
            CountDownLatch latch = new CountDownLatch(k);
            
            // 写入数据到编码器
            encoder.put(data);
            encoder.complete();
            
            // 获取编码后的数据流
            UnicastProcessor<byte[]>[] dataFluxes = encoder.data();
            
            // 将数据分发到各个副本节点
            for (int i = 0; i < k; i++) {
                final int nodeIndex = i;
                final StorageNodeAdapter node = replicaNodes.get(i);
                final ReplicaDataReceiver receiver = receivers.get(i);
                
                dataFluxes[i].subscribe(
                    chunkData -> {
                        // 接收数据块
                        receiver.receiveData(chunkData);
                        
                        // 获取当前数据块索引
                        int chunkIndex = receiver.getReceivedPackages().size() - 1;
                        String chunkKey = indexManager.generateChunkKey(objectKey, chunkIndex);
                        
                        // 同时写入到实际的存储节点
                        try {
                            node.writeObjectAsync(node.getNodeId(), poolId, chunkKey, chunkData)
                                .thenAccept(success -> {
                                    if (success) {
                                        System.out.println("✓ 副本节点 " + node.getNodeId() + " 写入数据块成功: " + chunkKey);
                                        
                                        // 添加到索引管理器
                                        indexManager.addChunkInfo(objectKey, chunkIndex, chunkData.length, chunkKey, node.getNodeId());
                                    } else {
                                        System.err.println("✗ 副本节点 " + node.getNodeId() + " 写入数据块失败: " + chunkKey);
                                    }
                                })
                                .exceptionally(throwable -> {
                                    System.err.println("✗ 副本节点 " + node.getNodeId() + " 写入数据块异常: " + throwable.getMessage());
                                    return null;
                                });
                        } catch (Exception e) {
                            System.err.println("副本节点 " + node.getNodeId() + " 写入数据块异常: " + e.getMessage());
                        }
                    },
                    error -> {
                        System.err.println("副本节点 " + node.getNodeId() + " 接收数据失败: " + error.getMessage());
                        latch.countDown();
                    },
                    () -> {
                        System.out.println("副本节点 " + node.getNodeId() + " 接收完成");
                        latch.countDown();
                    }
                );
            }
            
            // 等待所有副本节点完成
            boolean completed = latch.await(30, TimeUnit.SECONDS);
            
            if (!completed) {
                System.err.println("复制超时");
                return new ReplicationResult(false, 0, replicaNodes.size(), 
                                           replicaNodes.stream().map(StorageNodeAdapter::getNodeId).collect(Collectors.toList()),
                                           System.currentTimeMillis() - startTime);
            }
            
            // 验证复制结果
            int successfulReplicas = 0;
            List<String> failedNodes = new ArrayList<>();
            
            for (int i = 0; i < replicaNodes.size(); i++) {
                ReplicaDataReceiver receiver = receivers.get(i);
                StorageNodeAdapter node = replicaNodes.get(i);
                
                if (receiver.isHealthy() && receiver.getData().length == data.length) {
                    successfulReplicas++;
                    replicaInfo.updateReplicaStatus(node.getNodeId(), ReplicaStatus.ACTIVE);
                } else {
                    failedNodes.add(node.getNodeId());
                    replicaInfo.updateReplicaStatus(node.getNodeId(), ReplicaStatus.FAILED);
                }
            }
            
            // 检查一致性要求
            boolean success = checkConsistency(successfulReplicas, replicaNodes.size(), writeConsistencyLevel);
            
            long replicationTime = System.currentTimeMillis() - startTime;
            
            System.out.println("分块复制完成 - 成功: " + success + 
                             ", 成功副本数: " + successfulReplicas + "/" + replicaNodes.size() +
                             ", 耗时: " + replicationTime + "ms");
            
            // 验证索引一致性
            ChunkIndexManager.IndexValidationResult validation = indexManager.validateIndex(objectKey);
            System.out.println("索引验证结果:");
            System.out.println(validation.toString());
            
            // 如果索引有问题，尝试自动修复
            if (!validation.isValid()) {
                System.out.println("检测到索引问题，尝试自动修复...");
                indexManager.autoRepairIndex(objectKey);
            }
            
            return new ReplicationResult(success, successfulReplicas, replicaNodes.size(), 
                                       failedNodes, replicationTime);
            
        } catch (Exception e) {
            System.err.println("分块复制过程中发生异常: " + e.getMessage());
            e.printStackTrace();
            return new ReplicationResult(false, 0, replicaNodes.size(), 
                                       replicaNodes.stream().map(StorageNodeAdapter::getNodeId).collect(Collectors.toList()),
                                       System.currentTimeMillis() - startTime);
        }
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
     * 修复副本 - 从任意活跃副本修复，支持分块恢复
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
        
        // 过滤出故障节点，然后随机选择一个活跃副本作为源
        List<StorageNodeAdapter> healthyActiveReplicas = activeReplicas.stream()
            .filter(StorageNodeAdapter::isHealthy)
            .collect(Collectors.toList());
        if (healthyActiveReplicas.isEmpty()) {
            return CompletableFuture.completedFuture(false);
        }
        Collections.shuffle(healthyActiveReplicas);
        StorageNodeAdapter sourceNode = healthyActiveReplicas.get(0);
        
        System.out.println("从副本 " + sourceNode.getNodeId() + " 修复副本 " + failedNode.getNodeId());
        
        return CompletableFuture.supplyAsync(() -> {
            try {
                // 使用分块恢复
                return repairReplicaWithChunking(objectKey, failedNode, sourceNode, poolId, replicaInfo);
            } catch (Exception e) {
                System.err.println("分块恢复过程中发生异常: " + e.getMessage());
                e.printStackTrace();
                return false;
            }
        });
    }

    /**
     * 使用分块处理修复副本
     */
    private boolean repairReplicaWithChunking(String objectKey, StorageNodeAdapter failedNode, 
                                            StorageNodeAdapter sourceNode, String poolId, 
                                            ReplicaInfo replicaInfo) {
        try {
            // 配置分块参数
            int packageSize = 128 * 1024;  // 128KB 分块大小
            
            System.out.println("使用分块恢复 - 分块大小: " + packageSize + " bytes");
            System.out.println("从源节点 " + sourceNode.getNodeId() + " 恢复数据到节点 " + failedNode.getNodeId());
            
            // 从索引管理器获取数据块总数
            ChunkIndexManager.ObjectIndexInfo objectIndex = indexManager.getObjectIndex(objectKey);
            int totalChunks = objectIndex != null ? objectIndex.getTotalChunks() : 0;
            
            if (totalChunks == 0) {
                System.err.println("无法获取对象索引信息: " + objectKey);
                return false;
            }
            
            // 从源节点读取所有数据块
            List<byte[]> dataChunks = new ArrayList<>();
            
            for (int chunkIndex = 0; chunkIndex < totalChunks; chunkIndex++) {
                String chunkKey = objectKey + "_chunk_" + chunkIndex;
                try {
                    System.out.println("尝试读取数据块: " + chunkKey);
                    byte[] chunkData = sourceNode.readObjectAsync(sourceNode.getNodeId(), poolId, chunkKey).get();
                    if (chunkData != null && chunkData.length > 0) {
                        dataChunks.add(chunkData);
                        System.out.println("从源节点读取数据块 " + chunkIndex + ", 大小: " + chunkData.length + " bytes");
                    } else {
                        System.err.println("数据块 " + chunkIndex + " 为空");
                    }
                } catch (Exception e) {
                    System.err.println("读取数据块 " + chunkIndex + " 异常: " + e.getMessage());
                }
            }
            
            if (dataChunks.isEmpty()) {
                System.err.println("没有找到可恢复的数据块");
                System.err.println("请检查源节点 " + sourceNode.getNodeId() + " 是否包含对象 " + objectKey + " 的数据块");
                return false;
            }
            
            // 合并所有数据块
            ByteArrayOutputStream mergedData = new ByteArrayOutputStream();
            for (byte[] chunk : dataChunks) {
                mergedData.write(chunk);
            }
            byte[] originalData = mergedData.toByteArray();
            
            System.out.println("合并数据完成，总大小: " + originalData.length + " bytes");
            
            // 创建副本编码器进行恢复
            ReplicaEncoder recoveryEncoder = new ReplicaEncoder(1, 0, packageSize);
            ReplicaDataReceiver recoveryReceiver = new ReplicaDataReceiver(failedNode.getNodeId());
            
            // 执行恢复过程
            CountDownLatch latch = new CountDownLatch(1);
            
            // 写入数据到编码器
            recoveryEncoder.put(originalData);
            recoveryEncoder.complete();
            
            // 获取编码后的数据流
            UnicastProcessor<byte[]> recoveryFlux = recoveryEncoder.data()[0];
            
            recoveryFlux.subscribe(
                chunkData -> {
                    // 接收数据块
                    recoveryReceiver.receiveData(chunkData);
                    
                    // 写入到恢复的节点
                    try {
                        String chunkKey = objectKey + "_chunk_" + (recoveryReceiver.getReceivedPackages().size() - 1);
                        System.out.println("写入恢复数据块: " + chunkKey + ", 大小: " + chunkData.length + " bytes");
                        failedNode.writeObjectAsync(failedNode.getNodeId(), poolId, chunkKey, chunkData)
                            .thenAccept(success -> {
                                if (success) {
                                    System.out.println("✓ 恢复节点写入数据块成功: " + chunkKey);
                                } else {
                                    System.err.println("✗ 恢复节点写入数据块失败: " + chunkKey);
                                }
                            })
                            .exceptionally(throwable -> {
                                System.err.println("✗ 恢复节点写入数据块异常: " + throwable.getMessage());
                                return null;
                            });
                    } catch (Exception e) {
                        System.err.println("恢复节点写入数据块异常: " + e.getMessage());
                    }
                },
                error -> {
                    System.err.println("恢复数据接收失败: " + error.getMessage());
                    latch.countDown();
                },
                () -> {
                    System.out.println("恢复数据接收完成");
                    latch.countDown();
                }
            );
            
            // 等待恢复完成
            boolean completed = latch.await(30, TimeUnit.SECONDS);
            
            if (!completed) {
                System.err.println("恢复超时");
                return false;
            }
            
            // 验证恢复结果
            if (recoveryReceiver.isHealthy() && recoveryReceiver.getData().length == originalData.length) {
                replicaInfo.updateReplicaStatus(failedNode.getNodeId(), ReplicaStatus.ACTIVE);
                System.out.println("✓ 副本修复成功: " + objectKey + " -> " + failedNode.getNodeId());
                return true;
            } else {
                replicaInfo.updateReplicaStatus(failedNode.getNodeId(), ReplicaStatus.FAILED);
                System.err.println("✗ 副本修复失败: " + objectKey + " -> " + failedNode.getNodeId());
                System.err.println("期望数据大小: " + originalData.length + ", 实际数据大小: " + recoveryReceiver.getData().length);
                return false;
            }
            
        } catch (Exception e) {
            System.err.println("分块恢复过程中发生异常: " + e.getMessage());
            e.printStackTrace();
            replicaInfo.updateReplicaStatus(failedNode.getNodeId(), ReplicaStatus.FAILED);
            return false;
        }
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

    /**
     * 基于地理位置选择节点
     */
    private List<StorageNodeAdapter> selectGeographicNodes(List<StorageNodeAdapter> nodes, int count) {
        // 简单实现：按节点ID排序，模拟地理位置分布
        return nodes.stream()
            .sorted(Comparator.comparing(StorageNodeAdapter::getNodeId))
            .limit(count)
            .collect(Collectors.toList());
    }

    /**
     * 副本编码器 - 支持数据分块处理
     */
    public static class ReplicaEncoder {
        private UnicastProcessor<byte[]>[] dataFluxes;
        private byte[] srcBytes;
        private int index = 0;
        private int packageSize;
        private long size = 0L;

        @SuppressWarnings("unchecked")
        public ReplicaEncoder(int k, int m, int packageSize) {
            this.packageSize = packageSize;
            this.dataFluxes = new UnicastProcessor[k + m];

            for (int i = 0; i < k + m; i++) {
                dataFluxes[i] = UnicastProcessor.create();
            }

            srcBytes = new byte[packageSize];
            System.out.println("创建副本编码器，分块大小: " + packageSize + " bytes");
        }

        public void put(byte[] bytes) {
            size += bytes.length;
            int i = 0;

            while (i < bytes.length) {
                int copyLen = Math.min(bytes.length - i, srcBytes.length - index);
                System.arraycopy(bytes, i, srcBytes, index, copyLen);
                index += copyLen;
                i += copyLen;

                // 分块满了，立即写入所有副本
                if (index == srcBytes.length) {
                    flush();
                }
            }
        }

        protected void flush() {
            System.out.println("Flush 分块数据，大小: " + index + " bytes");

            // 将完整分块同时写入所有副本
            for (int i = 0; i < dataFluxes.length; i++) {
                byte[] packageData = new byte[index];
                System.arraycopy(srcBytes, 0, packageData, 0, index);
                dataFluxes[i].onNext(packageData);
                System.out.println("  发送到副本 " + i + ": " + packageData.length + " bytes");
            }

            index = 0;
            srcBytes = new byte[packageSize];
        }

        public void complete() {
            if (index != 0) {
                lastFlush();
            }

            for (UnicastProcessor<byte[]> data : dataFluxes) {
                data.onComplete();
            }

            System.out.println("编码完成，总数据大小: " + size + " bytes");
        }

        private void lastFlush() {
            System.out.println("Flush 最后分块数据，大小: " + index + " bytes");

            byte[] bytes = new byte[index];
            System.arraycopy(srcBytes, 0, bytes, 0, index);

            for (int i = 0; i < dataFluxes.length; i++) {
                dataFluxes[i].onNext(bytes);
                System.out.println("  发送到副本 " + i + ": " + bytes.length + " bytes");
            }

            index = 0;
        }

        public UnicastProcessor<byte[]>[] data() {
            return dataFluxes;
        }
    }

    /**
     * 副本数据接收器
     */
    public static class ReplicaDataReceiver {
        private final String nodeId;
        private final ByteArrayOutputStream dataBuffer;
        private final List<byte[]> receivedPackages;
        private boolean isHealthy = true;

        public ReplicaDataReceiver(String nodeId) {
            this.nodeId = nodeId;
            this.dataBuffer = new ByteArrayOutputStream();
            this.receivedPackages = new ArrayList<>();
        }

        public void receiveData(byte[] data) {
            if (!isHealthy) {
                System.out.println("副本节点 " + nodeId + " 故障，无法接收数据");
                return;
            }

            try {
                dataBuffer.write(data);
                receivedPackages.add(data);
                System.out.println("副本节点 " + nodeId + " 接收数据包，大小: " + data.length + " bytes");
            } catch (IOException e) {
                System.err.println("副本节点 " + nodeId + " 写入数据失败: " + e.getMessage());
            }
        }

        public byte[] getData() {
            return dataBuffer.toByteArray();
        }

        public List<byte[]> getReceivedPackages() {
            return receivedPackages;
        }

        public boolean isHealthy() {
            return isHealthy;
        }

        public void setHealthy(boolean healthy) {
            this.isHealthy = healthy;
        }

        public String getNodeId() {
            return nodeId;
        }

        public void reset() {
            dataBuffer.reset();
            receivedPackages.clear();
        }
    }
}
