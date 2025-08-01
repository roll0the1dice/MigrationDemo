package org.example;

import io.vertx.core.Vertx;

import java.util.concurrent.CompletableFuture;

/**
 * 测试使用ClusterManager节点选择方法的多副本策略
 */
public class ClusterManagerReplicationTest {

    public static void main(String[] args) {
        System.out.println("=== ClusterManager节点选择多副本策略测试 ===\n");

        // 1. 创建Vert.x实例
        Vertx vertx = Vertx.vertx();
        
        // 2. 创建集群管理器
        ClusterManager clusterManager = new ClusterManager(vertx);

        // 3. 创建多个存储节点
        StorageNodeAdapter node1 = clusterManager.createAndAddNodeSync("node1", "192.168.1.10", 8080);
        StorageNodeAdapter node2 = clusterManager.createAndAddNodeSync("node2", "192.168.1.11", 8080);
        StorageNodeAdapter node3 = clusterManager.createAndAddNodeSync("node3", "192.168.1.12", 8080);
        StorageNodeAdapter node4 = clusterManager.createAndAddNodeSync("node4", "192.168.1.13", 8080);

        // 4. 为每个节点添加存储池
        node1.addPool("test_pool", "MEMORY");
        node2.addPool("test_pool", "MEMORY");
        node3.addPool("test_pool", "MEMORY");
        node4.addPool("test_pool", "MEMORY");

        // 5. 创建复制策略
        ReplicationStrategy strategy = new ReplicationStrategy(
            3, // 3副本
            ReplicationStrategy.ConsistencyLevel.QUORUM, // 写入一致性
            ReplicationStrategy.ConsistencyLevel.QUORUM, // 读取一致性
            true, // 异步复制
            ReplicationStrategy.ReplicaSelectionStrategy.LOAD_BASED // 基于负载选择
        );

        // 6. 测试多个对象的复制
        testMultipleObjects(strategy, clusterManager);

        // 7. 等待测试完成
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
     * 测试多个对象的复制
     */
    private static void testMultipleObjects(ReplicationStrategy strategy, ClusterManager clusterManager) {
        String objectKey = "cluster_manager_test_object";
        String testData = "集群管理器测试数据";

        System.out.println("对象Key: " + objectKey);
        System.out.println("测试数据: " + testData);

        CompletableFuture<ReplicationStrategy.ReplicationResult> replicationFuture = 
            strategy.replicate(objectKey, testData.getBytes(), clusterManager, "test_pool");

        final int index = 0; // 只有一个对象，索引为0
        replicationFuture.thenAccept(result -> {
            System.out.println("对象 " + (index + 1) + " 复制结果:");
            System.out.println("  成功: " + result.isSuccess());
            System.out.println("  成功副本数: " + result.getSuccessfulReplicas() + "/" + result.getTotalReplicas());
            System.out.println("  复制耗时: " + result.getReplicationTime() + "ms");

            // 显示副本信息
            ReplicationStrategy.ReplicaInfo replicaInfo = strategy.getReplicaInfo(objectKey);
            if (replicaInfo != null) {
                System.out.println("副本节点: " + replicaInfo.getReplicaNodeIds());
                System.out.println("活跃副本数: " + replicaInfo.getActiveReplicaCount());
            }

            // 显示统计信息
            ReplicationStrategy.ReplicationStatistics stats = strategy.getStatistics();
            System.out.println("\n=== 最终统计信息 ===");
            System.out.println("总对象数: " + stats.getTotalObjects());
            System.out.println("复制因子: " + stats.getReplicationFactor());
            System.out.println("活跃副本数: " + stats.getActiveReplicas() + "/" + stats.getTotalReplicas());
            System.out.println("健康率: " + String.format("%.2f%%", stats.getReplicaHealthRate() * 100));
        }).exceptionally(throwable -> {
            System.err.println("对象 " + (index + 1) + " 复制失败: " + throwable.getMessage());
            return null;
        });
    }
} 