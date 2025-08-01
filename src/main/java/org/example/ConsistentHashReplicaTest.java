package org.example;

import io.vertx.core.Vertx;
import java.util.concurrent.CompletableFuture;
import java.util.List;
import java.util.stream.Collectors;

/**
 * 一致性哈希多副本选择测试
 * 验证使用一致性哈希选择多个副本节点的功能
 */
public class ConsistentHashReplicaTest {

    public static void main(String[] args) {
        System.out.println("=== 一致性哈希多副本选择测试 ===\n");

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

        // 5. 测试一致性哈希多副本选择
        testConsistentHashReplicaSelection(clusterManager);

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
     * 测试一致性哈希多副本选择
     */
    private static void testConsistentHashReplicaSelection(ClusterManager clusterManager) {
        System.out.println("=== 一致性哈希多副本选择测试 ===");
        
        // 创建复制策略 - 使用一致性哈希选择副本
        ReplicationStrategy strategy = new ReplicationStrategy(
            3, // 3副本
            ReplicationStrategy.ConsistencyLevel.QUORUM, // 写入一致性
            ReplicationStrategy.ConsistencyLevel.QUORUM, // 读取一致性
            true, // 异步复制
            ReplicationStrategy.ReplicaSelectionStrategy.LOAD_BASED // 这个参数现在被忽略，使用一致性哈希
        );

        // 测试多个对象，验证一致性哈希的分布
        for (int i = 1; i <= 10; i++) {
            String objectKey = "consistent_hash_test_" + i;
            String testData = "一致性哈希测试数据_" + i;
            
            System.out.println("\n--- 测试对象 " + i + " ---");
            System.out.println("对象Key: " + objectKey);
            System.out.println("测试数据: " + testData);

            CompletableFuture<ReplicationStrategy.ReplicationResult> replicationFuture = 
                strategy.replicate(objectKey, testData.getBytes(), clusterManager, "test_pool");

            replicationFuture.thenAccept(result -> {
                System.out.println("复制结果: " + result.isSuccess() + 
                                 " (成功副本: " + result.getSuccessfulReplicas() + "/" + result.getTotalReplicas() + ")");
                
                if (result.isSuccess()) {
                    // 显示选择的副本节点
                    ReplicationStrategy.ReplicaInfo replicaInfo = strategy.getReplicaInfo(objectKey);
                    if (replicaInfo != null) {
                        System.out.println("一致性哈希选择的副本: " + replicaInfo.getReplicaNodeIds());
                    }
                }
            }).exceptionally(throwable -> {
                System.err.println("复制异常: " + throwable.getMessage());
                return null;
            });
        }
    }
} 