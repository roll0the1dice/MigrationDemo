package org.example;

import io.vertx.core.Vertx;
import java.util.concurrent.CompletableFuture;
import java.util.List;
import java.util.stream.Collectors;

/**
 * 哈希环修复验证测试
 */
public class HashRingFixTest {

    public static void main(String[] args) {
        System.out.println("=== 哈希环修复验证测试 ===\n");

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

        // 5. 测试LoadBalancer
        testLoadBalancer(clusterManager);

        // 6. 测试复制策略
        testReplicationStrategy(clusterManager);

        // 7. 等待测试完成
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
     * 测试LoadBalancer
     */
    private static void testLoadBalancer(ClusterManager clusterManager) {
        System.out.println("=== LoadBalancer测试 ===");
        
        try {
            LoadBalancer loadBalancer = clusterManager.getLoadBalancer();
            
            // 测试节点选择
            String testKey = "test_object_key";
            String poolId = "test_pool";
            
            System.out.println("测试对象Key: " + testKey);
            System.out.println("测试存储池: " + poolId);
            
            StorageNodeAdapter selectedNode = loadBalancer.selectNode(
                clusterManager.getHealthyNodes(), testKey, poolId);
            
            if (selectedNode != null) {
                System.out.println("✓ 成功选择节点: " + selectedNode.getNodeId());
            } else {
                System.err.println("✗ 节点选择失败: 返回null");
            }
            
            // 测试多个对象的选择
            System.out.println("\n--- 测试多个对象选择 ---");
            for (int i = 1; i <= 10; i++) {
                String objectKey = "test_object_" + i;
                StorageNodeAdapter node = loadBalancer.selectNode(
                    clusterManager.getHealthyNodes(), objectKey, poolId);
                System.out.println("对象 " + objectKey + " -> 节点: " + 
                                 (node != null ? node.getNodeId() : "null"));
            }
            
        } catch (Exception e) {
            System.err.println("✗ LoadBalancer测试失败: " + e.getMessage());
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

        String objectKey = "hash_ring_fix_test_object";
        String testData = "哈希环修复测试数据";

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
                
                // 测试读取副本选择
                testReadReplicaSelection(strategy, objectKey, clusterManager);
            } else {
                System.err.println("✗ 复制测试失败！");
            }
        }).exceptionally(throwable -> {
            System.err.println("复制测试异常: " + throwable.getMessage());
            throwable.printStackTrace();
            return null;
        });
    }

    /**
     * 测试读取副本选择
     */
    private static void testReadReplicaSelection(ReplicationStrategy strategy, String objectKey, ClusterManager clusterManager) {
        System.out.println("\n=== 读取副本选择测试 ===");
        
        List<StorageNodeAdapter> readReplicas = strategy.selectReadReplicas(objectKey, clusterManager);
        System.out.println("选择的读取副本: " + readReplicas.stream()
            .map(StorageNodeAdapter::getNodeId)
            .collect(Collectors.joining(", ")));
        
        if (!readReplicas.isEmpty()) {
            System.out.println("✓ 读取副本选择成功！");
        } else {
            System.err.println("✗ 读取副本选择失败！");
        }
    }
} 