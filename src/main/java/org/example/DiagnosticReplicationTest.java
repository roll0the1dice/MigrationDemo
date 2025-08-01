package org.example;

import io.vertx.core.Vertx;

import java.util.concurrent.CompletableFuture;
import java.util.List;

/**
 * 诊断复制失败原因的测试
 */
public class DiagnosticReplicationTest {

    public static void main(String[] args) {
        System.out.println("=== 诊断复制失败原因的测试 ===\n");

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

        // 5. 诊断节点状态
        diagnoseNodes(clusterManager);

        // 6. 测试单个节点的写入
        testSingleNodeWrite(clusterManager);

        // 7. 等待测试完成
        try {
            Thread.sleep(3000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            clusterManager.close();
            vertx.close();
            System.out.println("\n=== 诊断测试完成 ===");
        }
    }

    /**
     * 诊断节点状态
     */
    private static void diagnoseNodes(ClusterManager clusterManager) {
        System.out.println("=== 节点状态诊断 ===");
        
        for (StorageNodeAdapter node : clusterManager.getHealthyNodes()) {
            System.out.println("\n节点: " + node.getNodeId());
            System.out.println("  健康状态: " + node.isHealthy());
            System.out.println("  部署状态: " + node.isDeployed());
            System.out.println("  状态: " + node.getStatus());
            
            // 检查存储池
            try {
                List<PoolInfo> poolInfoList = node.getPoolInfo();
                System.out.println("  存储池数量: " + poolInfoList.size());
                for (PoolInfo poolInfo : poolInfoList) {
                    System.out.println("    池: " + poolInfo.getPoolId() + 
                                     " (类型: " + poolInfo.getPoolType() + 
                                     ", 对象数: " + poolInfo.getObjectCount() + ")");
                }
            } catch (Exception e) {
                System.err.println("  获取池信息失败: " + e.getMessage());
            }
        }
    }

    /**
     * 测试单个节点的写入
     */
    private static void testSingleNodeWrite(ClusterManager clusterManager) {
        System.out.println("\n=== 单个节点写入测试 ===");
        
        StorageNodeAdapter testNode = clusterManager.getHealthyNodes().get(0);
        String testKey = "diagnostic_test_key";
        String testData = "诊断测试数据";
        String poolId = "test_pool";
        
        System.out.println("测试节点: " + testNode.getNodeId());
        System.out.println("测试Key: " + testKey);
        System.out.println("测试数据: " + testData);
        System.out.println("存储池: " + poolId);
        
        // 测试写入
        CompletableFuture<Boolean> writeFuture = 
            testNode.writeObjectAsync(testNode.getNodeId(), poolId, testKey, testData.getBytes());
        
        writeFuture.thenAccept(success -> {
            System.out.println("写入结果: " + (success ? "成功" : "失败"));
            
            if (success) {
                // 测试读取
                CompletableFuture<byte[]> readFuture = 
                    testNode.readObjectAsync(testNode.getNodeId(), poolId, testKey);
                
                readFuture.thenAccept(data -> {
                    if (data != null) {
                        System.out.println("读取结果: 成功");
                        System.out.println("读取数据: " + new String(data));
                    } else {
                        System.err.println("读取结果: 失败 (数据为null)");
                    }
                }).exceptionally(throwable -> {
                    System.err.println("读取异常: " + throwable.getMessage());
                    return null;
                });
            }
        }).exceptionally(throwable -> {
            System.err.println("写入异常: " + throwable.getMessage());
            return null;
        });
    }
} 