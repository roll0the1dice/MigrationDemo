package org.example;

import io.vertx.core.Vertx;

import java.util.concurrent.CompletableFuture;
import java.util.List;

/**
 * 详细诊断测试 - 找出空指针异常的具体原因
 */
public class DetailedDiagnosticTest {

    public static void main(String[] args) {
        System.out.println("=== 详细诊断测试 ===\n");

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

        // 5. 详细诊断节点状态
        diagnoseNodes(clusterManager);

        // 6. 测试LoadBalancer
        testLoadBalancer(clusterManager);

        // 7. 等待测试完成
        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            clusterManager.close();
            vertx.close();
            System.out.println("\n=== 诊断测试完成 ===");
        }
    }

    /**
     * 详细诊断节点状态
     */
    private static void diagnoseNodes(ClusterManager clusterManager) {
        System.out.println("=== 节点状态详细诊断 ===");
        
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
                
                // 检查特定存储池
                StoragePool testPool = node.getPool("test_pool");
                if (testPool != null) {
                    System.out.println("  ✓ 找到存储池: test_pool");
                } else {
                    System.err.println("  ✗ 未找到存储池: test_pool");
                }
            } catch (Exception e) {
                System.err.println("  获取池信息失败: " + e.getMessage());
                e.printStackTrace();
            }
        }
    }

    /**
     * 测试LoadBalancer
     */
    private static void testLoadBalancer(ClusterManager clusterManager) {
        System.out.println("\n=== LoadBalancer测试 ===");
        
        try {
            // 测试节点选择
            String testKey = "test_object_key";
            String poolId = "test_pool";
            
            System.out.println("测试对象Key: " + testKey);
            System.out.println("测试存储池: " + poolId);
            
            StorageNodeAdapter selectedNode = clusterManager.getLoadBalancer().selectNode(
                clusterManager.getHealthyNodes(), testKey, poolId);
            
            if (selectedNode != null) {
                System.out.println("✓ 成功选择节点: " + selectedNode.getNodeId());
            } else {
                System.err.println("✗ 节点选择失败: 返回null");
            }
            
        } catch (Exception e) {
            System.err.println("✗ LoadBalancer测试失败: " + e.getMessage());
            e.printStackTrace();
        }
    }
} 