package org.example;

import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * 多副本策略演示
 */
public class ReplicationDemo {

    public static void main(String[] args) {
        System.out.println("=== 多副本策略演示 ===\n");

        // 1. 创建Vert.x实例
        Vertx vertx = Vertx.vertx();
        
        // 2. 创建集群管理器
        ClusterManager clusterManager = new ClusterManager(vertx);

        // 3. 创建多个存储节点
        StorageNodeAdapter node1 = clusterManager.createAndAddNodeSync("node1", "192.168.1.10", 8080);
        StorageNodeAdapter node2 = clusterManager.createAndAddNodeSync("node2", "192.168.1.11", 8080);
        StorageNodeAdapter node3 = clusterManager.createAndAddNodeSync("node3", "192.168.1.12", 8080);
        StorageNodeAdapter node4 = clusterManager.createAndAddNodeSync("node4", "192.168.1.13", 8080);
        StorageNodeAdapter node5 = clusterManager.createAndAddNodeSync("node5", "192.168.1.14", 8080);

        // 4. 为每个节点添加存储池
        node1.addPool("replication_pool", "MEMORY");
        node2.addPool("replication_pool", "MEMORY");
        node3.addPool("replication_pool", "MEMORY");
        node4.addPool("replication_pool", "MEMORY");
        node5.addPool("replication_pool", "MEMORY");

        // 5. 测试不同的复制策略
        testReplicationStrategies(clusterManager);

        // 6. 测试一致性级别
        testConsistencyLevels(clusterManager);

        // 7. 测试副本选择策略
        testReplicaSelectionStrategies(clusterManager);

        // 8. 测试副本修复
        testReplicaRepair(clusterManager);

        // 9. 清理资源
        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            clusterManager.close();
            vertx.close();
        }
    }

    /**
     * 测试不同的复制策略
     */
    private static void testReplicationStrategies(ClusterManager clusterManager) {
        System.out.println("--- 测试复制策略 ---");

        // 测试1: 默认复制策略 (3副本，QUORUM一致性)
        System.out.println("\n1. 默认复制策略 (3副本，QUORUM一致性)");
        ReplicationStrategy defaultStrategy = new ReplicationStrategy();
        testReplication(defaultStrategy, clusterManager, "object1", "默认策略测试数据");

        // 测试2: 高可用复制策略 (5副本，ONE一致性)
        System.out.println("\n2. 高可用复制策略 (5副本，ONE一致性)");
        ReplicationStrategy highAvailabilityStrategy = new ReplicationStrategy(
            5, ReplicationStrategy.ConsistencyLevel.ONE, ReplicationStrategy.ConsistencyLevel.ONE,
            true, ReplicationStrategy.ReplicaSelectionStrategy.RANDOM
        );
        testReplication(highAvailabilityStrategy, clusterManager, "object2", "高可用策略测试数据");

        // 测试3: 强一致性复制策略 (3副本，ALL一致性)
        System.out.println("\n3. 强一致性复制策略 (3副本，ALL一致性)");
        ReplicationStrategy strongConsistencyStrategy = new ReplicationStrategy(
            3, ReplicationStrategy.ConsistencyLevel.ALL, ReplicationStrategy.ConsistencyLevel.ALL,
            false, ReplicationStrategy.ReplicaSelectionStrategy.LOAD_BASED
        );
        testReplication(strongConsistencyStrategy, clusterManager, "object3", "强一致性策略测试数据");
    }

    /**
     * 测试一致性级别
     */
    private static void testConsistencyLevels(ClusterManager clusterManager) {
        System.out.println("\n--- 测试一致性级别 ---");

        String[] objectKeys = {"consistency_obj1", "consistency_obj2", "consistency_obj3"};
        String testData = "一致性测试数据";

        // 测试ONE一致性
        System.out.println("\n1. ONE一致性 (只需要一个副本确认)");
        ReplicationStrategy oneStrategy = new ReplicationStrategy(
            3, ReplicationStrategy.ConsistencyLevel.ONE, ReplicationStrategy.ConsistencyLevel.ONE,
            true, ReplicationStrategy.ReplicaSelectionStrategy.RANDOM
        );
        testConsistencyLevel(oneStrategy, clusterManager, objectKeys[0], testData);

        // 测试QUORUM一致性
        System.out.println("\n2. QUORUM一致性 (需要多数副本确认)");
        ReplicationStrategy quorumStrategy = new ReplicationStrategy(
            3, ReplicationStrategy.ConsistencyLevel.QUORUM, ReplicationStrategy.ConsistencyLevel.QUORUM,
            true, ReplicationStrategy.ReplicaSelectionStrategy.LOAD_BASED
        );
        testConsistencyLevel(quorumStrategy, clusterManager, objectKeys[1], testData);

        // 测试ALL一致性
        System.out.println("\n3. ALL一致性 (需要所有副本确认)");
        ReplicationStrategy allStrategy = new ReplicationStrategy(
            3, ReplicationStrategy.ConsistencyLevel.ALL, ReplicationStrategy.ConsistencyLevel.ALL,
            false, ReplicationStrategy.ReplicaSelectionStrategy.ROUND_ROBIN
        );
        testConsistencyLevel(allStrategy, clusterManager, objectKeys[2], testData);
    }

    /**
     * 测试副本选择策略
     */
    private static void testReplicaSelectionStrategies(ClusterManager clusterManager) {
        System.out.println("\n--- 测试副本选择策略 ---");

        String testData = "副本选择策略测试数据";

        // 测试默认策略（使用ClusterManager的一致性哈希选择）
        System.out.println("\n1. 默认策略（使用ClusterManager的一致性哈希选择）");
        ReplicationStrategy defaultStrategy = new ReplicationStrategy(
            3, ReplicationStrategy.ConsistencyLevel.QUORUM, ReplicationStrategy.ConsistencyLevel.QUORUM,
            true, ReplicationStrategy.ReplicaSelectionStrategy.LOAD_BASED
        );
        testReplicaSelection(defaultStrategy, clusterManager, "default_obj", testData);

        // 测试高副本数策略
        System.out.println("\n2. 高副本数策略（5副本）");
        ReplicationStrategy highReplicaStrategy = new ReplicationStrategy(
            5, ReplicationStrategy.ConsistencyLevel.QUORUM, ReplicationStrategy.ConsistencyLevel.QUORUM,
            true, ReplicationStrategy.ReplicaSelectionStrategy.LOAD_BASED
        );
        testReplicaSelection(highReplicaStrategy, clusterManager, "high_replica_obj", testData);

        // 测试不同一致性级别
        System.out.println("\n3. 不同一致性级别测试");
        ReplicationStrategy oneConsistencyStrategy = new ReplicationStrategy(
            3, ReplicationStrategy.ConsistencyLevel.ONE, ReplicationStrategy.ConsistencyLevel.ONE,
            true, ReplicationStrategy.ReplicaSelectionStrategy.LOAD_BASED
        );
        testReplicaSelection(oneConsistencyStrategy, clusterManager, "one_consistency_obj", testData);
    }

    /**
     * 测试副本修复
     */
    private static void testReplicaRepair(ClusterManager clusterManager) {
        System.out.println("\n--- 测试副本修复 ---");

        String objectKey = "repair_test_obj";
        String testData = "副本修复测试数据";

        // 创建复制策略
        ReplicationStrategy strategy = new ReplicationStrategy(
            3, ReplicationStrategy.ConsistencyLevel.QUORUM, ReplicationStrategy.ConsistencyLevel.QUORUM,
            true, ReplicationStrategy.ReplicaSelectionStrategy.LOAD_BASED
        );

        // 1. 先进行正常复制
        System.out.println("1. 执行正常复制");
        
        CompletableFuture<ReplicationStrategy.ReplicationResult> replicationFuture = 
            strategy.replicate(objectKey, testData.getBytes(), clusterManager, "replication_pool");
        
        replicationFuture.thenAccept(result -> {
            System.out.println("复制结果: " + result);
            
            // 2. 模拟节点故障
            System.out.println("\n2. 模拟节点故障");
            ReplicationStrategy.ReplicaInfo replicaInfo = strategy.getReplicaInfo(objectKey);
            if (replicaInfo != null) {
                List<String> replicaNodes = replicaInfo.getReplicaNodeIds();
                if (!replicaNodes.isEmpty()) {
                    String failedNodeId = replicaNodes.get(0);
                    StorageNodeAdapter failedNode = clusterManager.getNode(failedNodeId);
                    
                    // 标记副本为失败状态
                    replicaInfo.updateReplicaStatus(failedNodeId, ReplicationStrategy.ReplicaStatus.FAILED);
                    System.out.println("模拟节点故障: " + failedNodeId);
                    
                    // 3. 执行副本修复
                    System.out.println("\n3. 执行副本修复");
                    strategy.repairReplica(objectKey, failedNode, clusterManager, "replication_pool")
                        .thenAccept(repairSuccess -> {
                            if (repairSuccess) {
                                System.out.println("✓ 副本修复成功");
                            } else {
                                System.err.println("✗ 副本修复失败");
                            }
                            
                            // 4. 显示修复后的状态
                            System.out.println("\n4. 修复后的副本状态");
                            ReplicationStrategy.ReplicaInfo updatedInfo = strategy.getReplicaInfo(objectKey);
                            if (updatedInfo != null) {
                                System.out.println("活跃副本: " + updatedInfo.getActiveReplicas());
                                System.out.println("副本状态: " + updatedInfo.getReplicaStatus());
                            }
                        });
                }
            }
        });
    }

    /**
     * 测试复制功能
     */
    private static void testReplication(ReplicationStrategy strategy, ClusterManager clusterManager,
                                       String objectKey, String data) {
        
        CompletableFuture<ReplicationStrategy.ReplicationResult> future = 
            strategy.replicate(objectKey, data.getBytes(), clusterManager, "replication_pool");
        
        future.thenAccept(result -> {
            System.out.println("复制结果: " + result);
            
            // 显示副本信息
            ReplicationStrategy.ReplicaInfo replicaInfo = strategy.getReplicaInfo(objectKey);
            if (replicaInfo != null) {
                System.out.println("副本节点: " + replicaInfo.getReplicaNodeIds());
                System.out.println("活跃副本数: " + replicaInfo.getActiveReplicaCount());
            }
        });
    }

    /**
     * 测试一致性级别
     */
    private static void testConsistencyLevel(ReplicationStrategy strategy, ClusterManager clusterManager,
                                           String objectKey, String data) {
        
        CompletableFuture<ReplicationStrategy.ReplicationResult> future = 
            strategy.replicate(objectKey, data.getBytes(), clusterManager, "replication_pool");
        
        future.thenAccept(result -> {
            System.out.println("复制结果: " + result);
            System.out.println("一致性检查: " + (result.isSuccess() ? "通过" : "失败"));
        });
    }

    /**
     * 测试副本选择策略
     */
    private static void testReplicaSelection(ReplicationStrategy strategy, ClusterManager clusterManager,
                                           String objectKey, String data) {
        
        CompletableFuture<ReplicationStrategy.ReplicationResult> future = 
            strategy.replicate(objectKey, data.getBytes(), clusterManager, "replication_pool");
        
        future.thenAccept(result -> {
            System.out.println("复制结果: " + result);
            
            // 显示选择的副本节点
            ReplicationStrategy.ReplicaInfo replicaInfo = strategy.getReplicaInfo(objectKey);
            if (replicaInfo != null) {
                System.out.println("副本节点: " + replicaInfo.getReplicaNodeIds());
            }
        });
    }
} 