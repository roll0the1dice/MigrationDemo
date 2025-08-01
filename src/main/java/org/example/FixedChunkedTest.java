package org.example;

import io.vertx.core.Vertx;
import java.util.concurrent.CompletableFuture;
import java.util.List;
import java.util.stream.Collectors;

/**
 * 修复后的分块复制测试
 * 验证索引修复后的分块复制和故障恢复功能
 */
public class FixedChunkedTest {

    public static void main(String[] args) {
        System.out.println("=== 修复后的分块复制测试 ===\n");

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

        // 5. 测试分块复制和故障恢复
        testChunkedReplicationAndRecovery(clusterManager);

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
     * 测试分块复制和故障恢复
     */
    private static void testChunkedReplicationAndRecovery(ClusterManager clusterManager) {
        System.out.println("=== 分块复制和故障恢复测试 ===");
        
        // 创建复制策略
        ReplicationStrategy strategy = new ReplicationStrategy(
            3, // 3副本
            ReplicationStrategy.ConsistencyLevel.QUORUM, // 写入一致性
            ReplicationStrategy.ConsistencyLevel.QUORUM, // 读取一致性
            true, // 异步复制
            ReplicationStrategy.ReplicaSelectionStrategy.LOAD_BASED // 使用一致性哈希选择
        );

        // 测试数据
        String objectKey = "fixed_chunked_test";
        byte[] testData = generateTestData(200 * 1024); // 200KB，会分成2个数据块

        System.out.println("对象Key: " + objectKey);
        System.out.println("数据大小: " + testData.length + " bytes (" + (testData.length / 1024) + "KB)");
        System.out.println("预计分块数量: " + (int) Math.ceil((double) testData.length / (128 * 1024)));
        System.out.println("预期数据块键名: " + objectKey + "_chunk_0, " + objectKey + "_chunk_1");

        // 执行复制
        CompletableFuture<ReplicationStrategy.ReplicationResult> replicationFuture = 
            strategy.replicate(objectKey, testData, clusterManager, "test_pool");

        replicationFuture.thenAccept(result -> {
            System.out.println("\n=== 复制结果 ===");
            System.out.println("成功: " + result.isSuccess());
            System.out.println("成功副本数: " + result.getSuccessfulReplicas() + "/" + result.getTotalReplicas());
            
            if (result.isSuccess()) {
                // 显示副本信息
                ReplicationStrategy.ReplicaInfo replicaInfo = strategy.getReplicaInfo(objectKey);
                if (replicaInfo != null) {
                    System.out.println("副本节点: " + replicaInfo.getReplicaNodeIds());
                    System.out.println("活跃副本数: " + replicaInfo.getActiveReplicaCount());
                }
                
                // 等待一段时间让数据写入完成
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                
                // 测试故障恢复
                testFaultRecovery(strategy, clusterManager, objectKey);
            }
        }).exceptionally(throwable -> {
            System.err.println("复制异常: " + throwable.getMessage());
            return null;
        });
    }

    /**
     * 测试故障恢复
     */
    private static void testFaultRecovery(ReplicationStrategy strategy, ClusterManager clusterManager, String objectKey) {
        System.out.println("\n=== 故障恢复测试 ===");
        
        // 获取副本信息
        ReplicationStrategy.ReplicaInfo replicaInfo = strategy.getReplicaInfo(objectKey);
        if (replicaInfo == null) {
            System.err.println("没有找到副本信息");
            return;
        }
        
        List<String> replicaNodeIds = replicaInfo.getReplicaNodeIds();
        if (replicaNodeIds.isEmpty()) {
            System.err.println("没有副本节点");
            return;
        }
        
        // 模拟某个副本节点故障
        String failedNodeId = replicaNodeIds.get(0);
        StorageNodeAdapter failedNode = clusterManager.getNode(failedNodeId);
        
        if (failedNode != null) {
            System.out.println("模拟副本节点故障: " + failedNodeId);
            System.out.println("预期从健康副本恢复数据块: " + objectKey + "_chunk_0, " + objectKey + "_chunk_1");
            
            // 执行故障恢复
            strategy.repairReplica(objectKey, failedNode, clusterManager, "test_pool")
                .thenAccept(success -> {
                    if (success) {
                        System.out.println("✓ 故障恢复成功");
                        
                        // 验证恢复后的状态
                        ReplicationStrategy.ReplicaInfo updatedInfo = strategy.getReplicaInfo(objectKey);
                        if (updatedInfo != null) {
                            System.out.println("恢复后的活跃副本: " + updatedInfo.getActiveReplicas());
                            System.out.println("恢复后的活跃副本数: " + updatedInfo.getActiveReplicaCount());
                        }
                    } else {
                        System.err.println("✗ 故障恢复失败");
                    }
                })
                .exceptionally(throwable -> {
                    System.err.println("故障恢复异常: " + throwable.getMessage());
                    return null;
                });
        }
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