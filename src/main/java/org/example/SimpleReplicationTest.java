package org.example;

import io.vertx.core.Vertx;

import java.util.concurrent.CompletableFuture;

/**
 * 简单的复制测试
 */
public class SimpleReplicationTest {

    public static void main(String[] args) {
        System.out.println("=== 简单复制测试 ===\n");

        // 1. 创建Vert.x实例
        Vertx vertx = Vertx.vertx();
        
        // 2. 创建集群管理器
        ClusterManager clusterManager = new ClusterManager(vertx);

        // 3. 创建存储节点
        StorageNodeAdapter node1 = clusterManager.createAndAddNodeSync("node1", "192.168.1.10", 8080);
        StorageNodeAdapter node2 = clusterManager.createAndAddNodeSync("node2", "192.168.1.11", 8080);
        StorageNodeAdapter node3 = clusterManager.createAndAddNodeSync("node3", "192.168.1.12", 8080);

        // 4. 为每个节点添加存储池
        node1.addPool("test_pool", "MEMORY");
        node2.addPool("test_pool", "MEMORY");
        node3.addPool("test_pool", "MEMORY");

        // 5. 显示集群信息
        System.out.println("=== 集群信息 ===");
        System.out.println("总节点数: " + clusterManager.getHealthyNodes().size());
        System.out.println("健康节点: " + clusterManager.getHealthyNodes().stream()
            .map(StorageNodeAdapter::getNodeId)
            .collect(java.util.stream.Collectors.joining(", ")));

        // 6. 创建复制策略
        ReplicationStrategy strategy = new ReplicationStrategy(
            2, // 2副本
            ReplicationStrategy.ConsistencyLevel.QUORUM, // 写入一致性
            ReplicationStrategy.ConsistencyLevel.QUORUM, // 读取一致性
            true, // 异步复制
            ReplicationStrategy.ReplicaSelectionStrategy.LOAD_BASED // 基于负载选择
        );

        // 7. 测试复制功能
        testReplication(strategy, clusterManager);

        // 8. 等待测试完成
        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            clusterManager.close();
            vertx.close();
            System.out.println("\n=== 测试完成 ===");
        }
    }

    /**
     * 测试复制功能
     */
    private static void testReplication(ReplicationStrategy strategy, ClusterManager clusterManager) {
        String objectKey = "simple_test_object";
        String testData = "简单测试数据";

        System.out.println("\n=== 开始复制测试 ===");
        System.out.println("对象Key: " + objectKey);
        System.out.println("测试数据: " + testData);

        CompletableFuture<ReplicationStrategy.ReplicationResult> replicationFuture = 
            strategy.replicate(objectKey, testData.getBytes(), clusterManager, "test_pool");

        replicationFuture.thenAccept(result -> {
            System.out.println("\n=== 复制结果 ===");
            System.out.println("成功: " + result.isSuccess());
            System.out.println("成功副本数: " + result.getSuccessfulReplicas() + "/" + result.getTotalReplicas());
            System.out.println("复制耗时: " + result.getReplicationTime() + "ms");
            System.out.println("失败节点: " + result.getFailedNodes());

            if (result.isSuccess()) {
                System.out.println("✓ 复制测试成功！");
            } else {
                System.err.println("✗ 复制测试失败！");
            }
        }).exceptionally(throwable -> {
            System.err.println("复制测试异常: " + throwable.getMessage());
            throwable.printStackTrace();
            return null;
        });
    }
} 