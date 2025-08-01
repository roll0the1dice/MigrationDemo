package org.example;

import io.vertx.core.Vertx;

import java.util.concurrent.CompletableFuture;

/**
 * 节点选择逻辑测试
 */
public class NodeSelectionTest {

    public static void main(String[] args) {
        System.out.println("=== 节点选择逻辑测试 ===\n");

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

        // 5. 显示集群信息
        System.out.println("=== 集群信息 ===");
        System.out.println("总节点数: " + clusterManager.getHealthyNodes().size());
        System.out.println("健康节点: " + clusterManager.getHealthyNodes().stream()
            .map(StorageNodeAdapter::getNodeId)
            .collect(java.util.stream.Collectors.joining(", ")));

        // 6. 测试节点选择逻辑
        testNodeSelection(clusterManager);

        // 7. 测试复制策略
        testReplicationStrategy(clusterManager);

        // 8. 等待测试完成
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
     * 测试节点选择逻辑
     */
    private static void testNodeSelection(ClusterManager clusterManager) {
        System.out.println("\n=== 节点选择逻辑测试 ===");
        
        String objectKey = "test_object";
        String poolId = "test_pool";
        
        try {
            // 测试1: 没有排除节点
            System.out.println("\n--- 测试1: 没有排除节点 ---");
            StorageNodeAdapter node1 = clusterManager.selectNodeForMigration(objectKey, poolId, null);
            System.out.println("选择结果: " + (node1 != null ? node1.getNodeId() : "null"));
            
            // 测试2: 排除一个节点
            System.out.println("\n--- 测试2: 排除一个节点 ---");
            java.util.List<StorageNodeAdapter> excludeList = new java.util.ArrayList<>();
            excludeList.add(node1);
            StorageNodeAdapter node2 = clusterManager.selectNodeForMigration(objectKey + "_2", poolId, excludeList);
            System.out.println("选择结果: " + (node2 != null ? node2.getNodeId() : "null"));
            
            // 测试3: 排除多个节点
            System.out.println("\n--- 测试3: 排除多个节点 ---");
            excludeList.add(node2);
            StorageNodeAdapter node3 = clusterManager.selectNodeForMigration(objectKey + "_3", poolId, excludeList);
            System.out.println("选择结果: " + (node3 != null ? node3.getNodeId() : "null"));
            
        } catch (Exception e) {
            System.err.println("节点选择测试失败: " + e.getMessage());
            e.printStackTrace();
        }
    }

    /**
     * 测试复制策略
     */
    private static void testReplicationStrategy(ClusterManager clusterManager) {
        System.out.println("\n=== 复制策略测试 ===");
        
        // 创建复制策略
        ReplicationStrategy strategy = new ReplicationStrategy(
            3, // 3副本
            ReplicationStrategy.ConsistencyLevel.QUORUM, // 写入一致性
            ReplicationStrategy.ConsistencyLevel.QUORUM, // 读取一致性
            true, // 异步复制
            ReplicationStrategy.ReplicaSelectionStrategy.LOAD_BASED // 基于负载选择
        );

        String objectKey = "node_selection_test_object";
        String testData = "节点选择测试数据";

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