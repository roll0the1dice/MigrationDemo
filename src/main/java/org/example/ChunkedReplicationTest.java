package org.example;

import io.vertx.core.Vertx;
import java.util.concurrent.CompletableFuture;
import java.util.List;
import java.util.stream.Collectors;

/**
 * 分块复制测试
 * 验证整合了ReplicaDemo功能的分块复制策略
 */
public class ChunkedReplicationTest {

    public static void main(String[] args) {
        System.out.println("=== 分块复制测试 ===\n");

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

        // 5. 测试分块复制功能
        testChunkedReplication(clusterManager);

        // 6. 等待测试完成
        try {
            Thread.sleep(5000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            clusterManager.close();
            vertx.close();
            System.out.println("\n=== 测试完成 ===");
        }
    }

    /**
     * 测试分块复制功能
     */
    private static void testChunkedReplication(ClusterManager clusterManager) {
        System.out.println("=== 分块复制功能测试 ===");
        
        // 创建复制策略 - 使用分块处理
        ReplicationStrategy strategy = new ReplicationStrategy(
            3, // 3副本
            ReplicationStrategy.ConsistencyLevel.QUORUM, // 写入一致性
            ReplicationStrategy.ConsistencyLevel.QUORUM, // 读取一致性
            true, // 异步复制
            ReplicationStrategy.ReplicaSelectionStrategy.LOAD_BASED // 使用一致性哈希选择
        );

        // 测试不同大小的数据
        testDataSizes(strategy, clusterManager);
    }

    /**
     * 测试不同大小的数据
     */
    private static void testDataSizes(ReplicationStrategy strategy, ClusterManager clusterManager) {
        try {
            // 测试小数据（小于分块大小）
            testReplication(strategy, clusterManager, "small_data", generateTestData(50 * 1024), "小数据测试").get();
            
            // 测试中等数据（等于分块大小）
            testReplication(strategy, clusterManager, "medium_data", generateTestData(128 * 1024), "中等数据测试").get();
            
            // 测试大数据（大于分块大小）
            testReplication(strategy, clusterManager, "large_data", generateTestData(500 * 1024), "大数据测试").get();
        } catch (Exception e) {
            System.err.println("测试异常: " + e.getMessage());
        }
    }

    /**
     * 测试复制功能
     */
    private static CompletableFuture<Void> testReplication(ReplicationStrategy strategy, ClusterManager clusterManager,
                                       String objectKey, byte[] testData, String testName) {
        System.out.println("\n--- " + testName + " ---");
        System.out.println("对象Key: " + objectKey);
        System.out.println("数据大小: " + testData.length + " bytes (" + (testData.length / 1024) + "KB)");
        System.out.println("预计分块数量: " + (int) Math.ceil((double) testData.length / (128 * 1024)));

        return strategy.replicate(objectKey, testData, clusterManager, "test_pool")
            .thenCompose(result -> {
                System.out.println("复制结果: " + result.isSuccess() + 
                                 " (成功副本: " + result.getSuccessfulReplicas() + "/" + result.getTotalReplicas() + ")");
                
                if (result.isSuccess()) {
                    // 显示副本信息
                    ReplicationStrategy.ReplicaInfo replicaInfo = strategy.getReplicaInfo(objectKey);
                    if (replicaInfo != null) {
                        System.out.println("副本节点: " + replicaInfo.getReplicaNodeIds());
                        System.out.println("活跃副本数: " + replicaInfo.getActiveReplicaCount());
                    }
                    
                    // 测试故障恢复
                    return testFaultTolerance(strategy, clusterManager, objectKey, testData);
                }
                return CompletableFuture.completedFuture(null);
            })
            .exceptionally(throwable -> {
                System.err.println("复制异常: " + throwable.getMessage());
                return null;
            });
    }

    /**
     * 测试故障恢复
     * 模拟某个一致性哈希选出的副本节点没有正确收到数据
     */
    private static CompletableFuture<Void> testFaultTolerance(ReplicationStrategy strategy, ClusterManager clusterManager,
                                          String objectKey, byte[] originalData) {
        System.out.println("\n--- 故障恢复测试 ---");
        
        // 获取副本信息
        ReplicationStrategy.ReplicaInfo replicaInfo = strategy.getReplicaInfo(objectKey);
        if (replicaInfo == null) {
            System.err.println("没有找到副本信息");
            return CompletableFuture.completedFuture(null);
        }
        
        List<String> replicaNodeIds = replicaInfo.getReplicaNodeIds();
        if (replicaNodeIds.isEmpty()) {
            System.err.println("没有副本节点");
            return CompletableFuture.completedFuture(null);
        }
        
        // 模拟某个副本节点故障
        String failedNodeId = replicaNodeIds.get(0);
        StorageNodeAdapter failedNode = clusterManager.getNode(failedNodeId);
        
        if (failedNode != null) {
            System.out.println("模拟副本节点故障: " + failedNodeId);
            
            // 执行故障恢复
            return strategy.repairReplica(objectKey, failedNode, clusterManager, "test_pool")
                .thenApply(success -> {
                    if (success) {
                        System.out.println("✓ 故障恢复成功");
                        
                        // 验证恢复后的状态
                        ReplicationStrategy.ReplicaInfo updatedInfo = strategy.getReplicaInfo(objectKey);
                        if (updatedInfo != null) {
                            System.out.println("恢复后的活跃副本: " + updatedInfo.getActiveReplicas());
                        }
                    } else {
                        System.err.println("✗ 故障恢复失败");
                    }
                    return (Void) null;
                })
                .exceptionally(throwable -> {
                    System.err.println("故障恢复异常: " + throwable.getMessage());
                    return null;
                });
        }
        return CompletableFuture.completedFuture(null);
    }

    /**
     * 生成测试数据
     */
    private static byte[] generateTestData(int size) {
        byte[] data = new byte[size];
        for (int i = 0; i < size; i++) {
            data[i] = (byte) (i % 256);
        }
        return data;
    }
} 