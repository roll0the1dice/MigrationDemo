package org.example;

import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;

import java.util.*;
import java.util.concurrent.CompletableFuture;

/**
 * Verticle-based存储节点演示
 */
public class VerticleNodeDemo {

    public static void main(String[] args) {
        System.out.println("=== Verticle-based存储节点演示 ===\n");

        // 1. 创建Vertx实例
        Vertx vertx = Vertx.vertx();

        // 2. 创建集群管理器
        ClusterManager clusterManager = new ClusterManager(vertx);

        // 3. 创建Verticle-based存储节点
        StorageNodeAdapter node1 = clusterManager.createAndAddNodeSync("node1", "192.168.1.10", 8080);
        StorageNodeAdapter node2 = clusterManager.createAndAddNodeSync("node2", "192.168.1.11", 8080);
        StorageNodeAdapter node3 = clusterManager.createAndAddNodeSync("node3", "192.168.1.12", 8080);

        // 4. 为每个节点添加存储池
        addPoolsToNodes(node1, node2, node3);

        // 5. 测试异步操作
        testAsyncOperations(node1, node2, node3);

        // 6. 测试一致性哈希
        testConsistentHashing(clusterManager);

        // 7. 显示集群统计
        displayClusterStats(clusterManager);

        // 8. 等待一段时间后关闭
        try {
            Thread.sleep(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            clusterManager.close();
            vertx.close();
        }

        System.out.println("=== 演示完成 ===");
    }

    /**
     * 为节点添加存储池
     */
    private static void addPoolsToNodes(StorageNodeAdapter... nodes) {
        System.out.println("--- 添加存储池 ---");
        
        for (StorageNodeAdapter node : nodes) {
            // 添加内存池
            node.addPool("memory_pool_1", "MEMORY");
            node.addPool("memory_pool_2", "MEMORY");
            
            System.out.println("节点 " + node.getNodeId() + " 添加了存储池");
        }
        System.out.println();
    }

    /**
     * 测试异步操作
     */
    private static void testAsyncOperations(StorageNodeAdapter... nodes) {
        System.out.println("--- 测试异步操作 ---");
        
        // 测试写入操作
        List<CompletableFuture<Boolean>> writeFutures = new ArrayList<>();
        
        for (int i = 0; i < nodes.length; i++) {
            StorageNodeAdapter node = nodes[i];
            String objectKey = "test_object_" + (i + 1);
            String data = "测试数据_" + (i + 1);
            
            CompletableFuture<Boolean> future = node.writeObjectAsync(node.getNodeId(), "memory_pool_1", objectKey, data.getBytes());
            writeFutures.add(future);
            
            future.thenAccept(success -> {
                if (success) {
                    System.out.println("异步写入成功: " + objectKey + " -> " + node.getNodeId());
                } else {
                    System.err.println("异步写入失败: " + objectKey);
                }
            });
        }
        
        // 等待所有写入完成
        CompletableFuture.allOf(writeFutures.toArray(new CompletableFuture[0])).join();
        
        // 测试读取操作
        System.out.println("\n--- 测试异步读取 ---");
        for (int i = 0; i < nodes.length; i++) {
            StorageNodeAdapter node = nodes[i];
            String objectKey = "test_object_" + (i + 1);
            
            node.readObjectAsync(node.getNodeId(), "memory_pool_1", objectKey)
                .thenAccept(data -> {
                    System.out.println("异步读取成功: " + objectKey + " -> " + new String(data));
                })
                .exceptionally(throwable -> {
                    System.err.println("异步读取失败: " + objectKey + " - " + throwable.getMessage());
                    return null;
                });
        }
        
        // 等待一段时间让异步操作完成
        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 测试一致性哈希
     */
    private static void testConsistentHashing(ClusterManager clusterManager) {
        System.out.println("\n--- 测试一致性哈希 ---");
        
        LoadBalancer loadBalancer = new LoadBalancer();
        List<StorageNodeAdapter> nodes = clusterManager.getHealthyNodes();
        
        // 生成测试对象
        List<String> testObjects = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            testObjects.add("hash_test_object_" + i);
        }
        
        // 测试负载分布
        loadBalancer.printDistribution(nodes, testObjects);
    }

    /**
     * 显示集群统计
     */
    private static void displayClusterStats(ClusterManager clusterManager) {
        System.out.println("\n--- 集群统计 ---");
        
        JsonObject stats = clusterManager.getClusterStatistics();
        System.out.println("总节点数: " + stats.getInteger("totalNodes"));
        System.out.println("健康节点数: " + stats.getInteger("healthyNodes"));
        
        List<JsonObject> nodeStats = stats.getJsonArray("nodes").getList();
        for (JsonObject nodeStat : nodeStats) {
            System.out.printf("节点 %s: %s:%d (健康: %s, 状态: %s)\n",
                nodeStat.getString("nodeId"),
                nodeStat.getString("host"),
                nodeStat.getInteger("port"),
                nodeStat.getBoolean("healthy"),
                nodeStat.getString("status"));
        }
    }
} 