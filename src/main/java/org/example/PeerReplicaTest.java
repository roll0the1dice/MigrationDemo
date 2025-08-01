package org.example;

import io.vertx.core.Vertx;
import java.util.concurrent.CompletableFuture;
import java.util.List;
import java.util.stream.Collectors;

/**
 * 等价副本测试
 * 验证所有副本都是等价的，不区分主从
 */
public class PeerReplicaTest {

    public static void main(String[] args) {
        System.out.println("=== 等价副本测试 ===\n");

        // 1. 创建Vert.x实例
        Vertx vertx = Vertx.vertx();
        
        // 2. 创建集群管理器
        ClusterManager clusterManager = new ClusterManager(vertx);

        // 3. 创建存储节点
        StorageNodeAdapter node1 = clusterManager.createAndAddNodeSync("node1", "192.168.1.10", 8080);
        StorageNodeAdapter node2 = clusterManager.createAndAddNodeSync("node2", "192.168.1.11", 8080);
        StorageNodeAdapter node3 = clusterManager.createAndAddNodeSync("node3", "192.168.1.12", 8080);
        StorageNodeAdapter node4 = clusterManager.createAndAddNodeSync("node4", "192.168.1.13", 8080);
        StorageNodeAdapter node5 = clusterManager.createAndAddNodeSync("node5", "192.168.1.14", 8080);

        // 4. 为每个节点添加存储池
        node1.addPool("test_pool", "MEMORY");
        node2.addPool("test_pool", "MEMORY");
        node3.addPool("test_pool", "MEMORY");
        node4.addPool("test_pool", "MEMORY");
        node5.addPool("test_pool", "MEMORY");

        // 5. 测试等价副本功能
        testPeerReplicaFunctionality(clusterManager);

        // 6. 等待测试完成
        try {
            Thread.sleep(3000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            clusterManager.close();
            vertx.close();
            System.out.println("\n=== 测试完成 ===");
        }
    }

    /**
     * 测试等价副本功能
     */
    private static void testPeerReplicaFunctionality(ClusterManager clusterManager) {
        System.out.println("=== 等价副本功能测试 ===");
        
        // 创建复制策略 - 所有副本都是等价的，使用一致性哈希选择
        ReplicationStrategy strategy = new ReplicationStrategy(
            3, // 3副本
            ReplicationStrategy.ConsistencyLevel.QUORUM, // 写入一致性
            ReplicationStrategy.ConsistencyLevel.QUORUM, // 读取一致性
            true, // 异步复制
            ReplicationStrategy.ReplicaSelectionStrategy.LOAD_BASED // 现在使用一致性哈希选择，此参数被忽略
        );

        // 测试多个对象
        for (int i = 1; i <= 5; i++) {
            String objectKey = "peer_replica_test_" + i;
            String testData = "等价副本测试数据_" + i;
            
            System.out.println("\n--- 测试对象 " + i + " ---");
            System.out.println("对象Key: " + objectKey);
            System.out.println("测试数据: " + testData);

            CompletableFuture<ReplicationStrategy.ReplicationResult> replicationFuture = 
                strategy.replicate(objectKey, testData.getBytes(), clusterManager, "test_pool");

            replicationFuture.thenAccept(result -> {
                System.out.println("复制结果: " + result.isSuccess() + 
                                 " (成功副本: " + result.getSuccessfulReplicas() + "/" + result.getTotalReplicas() + ")");
                
                if (result.isSuccess()) {
                    // 测试读取副本选择
                    testReadReplicaSelection(strategy, objectKey, clusterManager);
                    
                    // 测试副本信息
                    testReplicaInfo(strategy, objectKey);
                }
            }).exceptionally(throwable -> {
                System.err.println("复制异常: " + throwable.getMessage());
                return null;
            });
        }
    }

    /**
     * 测试读取副本选择
     */
    private static void testReadReplicaSelection(ReplicationStrategy strategy, String objectKey, ClusterManager clusterManager) {
        List<StorageNodeAdapter> readReplicas = strategy.selectReadReplicas(objectKey, clusterManager);
        System.out.println("读取副本: " + readReplicas.stream()
            .map(StorageNodeAdapter::getNodeId)
            .collect(Collectors.joining(", ")));
    }

    /**
     * 测试副本信息
     */
    private static void testReplicaInfo(ReplicationStrategy strategy, String objectKey) {
        ReplicationStrategy.ReplicaInfo replicaInfo = strategy.getReplicaInfo(objectKey);
        if (replicaInfo != null) {
            System.out.println("副本节点: " + replicaInfo.getReplicaNodeIds());
            System.out.println("活跃副本: " + replicaInfo.getActiveReplicas());
            System.out.println("活跃副本数: " + replicaInfo.getActiveReplicaCount());
        }
    }
} 