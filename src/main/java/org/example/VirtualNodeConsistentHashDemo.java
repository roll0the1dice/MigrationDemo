package org.example;

import io.vertx.core.Vertx;
import java.util.*;

/**
 * 虚拟节点一致性哈希算法演示
 * 展示虚拟节点如何改善负载分布的均匀性
 */
public class VirtualNodeConsistentHashDemo {

    public static void main(String[] args) {
        System.out.println("=== 虚拟节点一致性哈希算法演示 ===\n");

        // 1. 创建测试集群
        ClusterManager clusterManager = createTestCluster();

        // 2. 创建负载均衡器
        LoadBalancer loadBalancer = new LoadBalancer();

        // 3. 生成大量测试对象
        List<String> testObjects = generateTestObjects(100);

        // 4. 测试负载分布
        testLoadDistribution(loadBalancer, clusterManager, testObjects);

        // 5. 测试节点增减时的数据迁移
        testNodeScaling(loadBalancer, clusterManager, testObjects);

        System.out.println("=== 演示完成 ===");
        
        // 关闭集群管理器
        clusterManager.close();
    }

    /**
     * 创建测试集群
     */
    private static ClusterManager createTestCluster() {
        Vertx vertx = Vertx.vertx();
        ClusterManager clusterManager = new ClusterManager(vertx);

        // 创建5个节点，使用同步方法确保部署完成
        for (int i = 1; i <= 5; i++) {
            StorageNodeAdapter node = clusterManager.createAndAddNodeSync("node" + i, "192.168.1." + (10 + i), 8080);
            node.addPool("test_pool", "MEMORY");
        }

        System.out.println("创建了包含5个节点的测试集群");
        return clusterManager;
    }

    /**
     * 生成测试对象
     */
    private static List<String> generateTestObjects(int count) {
        List<String> objects = new ArrayList<>();
        Random random = new Random(42); // 固定种子确保可重现

        for (int i = 0; i < count; i++) {
            // 生成不同长度的对象名，模拟真实场景
            int length = 10 + random.nextInt(20);
            StringBuilder sb = new StringBuilder();
            for (int j = 0; j < length; j++) {
                sb.append((char) ('a' + random.nextInt(26)));
            }
            objects.add("object_" + i + "_" + sb.toString());
        }

        System.out.println("生成了 " + count + " 个测试对象");
        return objects;
    }

    /**
     * 测试负载分布
     */
    private static void testLoadDistribution(LoadBalancer loadBalancer, 
                                           ClusterManager clusterManager, 
                                           List<String> testObjects) {
        System.out.println("\n--- 负载分布测试 ---");

        List<StorageNodeAdapter> nodes = clusterManager.getHealthyNodes();
        
        // 测试负载分布
        loadBalancer.printDistribution(nodes, testObjects);

        // 计算分布的标准差
        Map<String, Integer> distribution = loadBalancer.getNodeDistribution(nodes, testObjects);
        double standardDeviation = calculateStandardDeviation(distribution.values());
        
        System.out.printf("负载分布标准差: %.2f\n", standardDeviation);
        System.out.printf("理想情况下，每个节点应该分配 %.0f 个对象\n", 
                         (double) testObjects.size() / nodes.size());
    }

    /**
     * 测试节点增减时的数据迁移
     */
    private static void testNodeScaling(LoadBalancer loadBalancer, 
                                       ClusterManager clusterManager, 
                                       List<String> testObjects) {
        System.out.println("\n--- 节点伸缩测试 ---");

        List<StorageNodeAdapter> originalNodes = clusterManager.getHealthyNodes();
        
        // 记录原始分布
        Map<String, Integer> originalDistribution = loadBalancer.getNodeDistribution(originalNodes, testObjects);
        
        // 添加新节点
        System.out.println("添加新节点 node6...");
        StorageNodeAdapter newNode = clusterManager.createAndAddNode("node6", "192.168.1.16", 8080);
        newNode.addPool("test_pool", "MEMORY");
        
        List<StorageNodeAdapter> newNodes = clusterManager.getHealthyNodes();
        
        // 计算需要迁移的对象数量
        // 这里花费了大量的时间
        int migratedObjects = 0;
        for (String objectKey : testObjects) {
            StorageNodeAdapter originalNode = loadBalancer.selectNode(originalNodes, objectKey, "test_pool");
            StorageNodeAdapter newNode_ = loadBalancer.selectNode(newNodes, objectKey, "test_pool");
            
            if (!originalNode.getNodeId().equals(newNode_.getNodeId())) {
                migratedObjects++;
            }
        }
        
        double migrationRate = (double) migratedObjects / testObjects.size() * 100;
        System.out.printf("添加节点后，需要迁移的对象数量: %d (%.2f%%)\n", migratedObjects, migrationRate);
        
        // 显示新的分布
        loadBalancer.printDistribution(newNodes, testObjects);
        
        // 移除节点
        System.out.println("移除节点 node6...");
        clusterManager.removeNode("node6");
        
        List<StorageNodeAdapter> finalNodes = clusterManager.getHealthyNodes();
        
        // 计算移除节点后的迁移
        int migratedObjectsAfterRemoval = 0;
        for (String objectKey : testObjects) {
            StorageNodeAdapter newNode_ = loadBalancer.selectNode(newNodes, objectKey, "test_pool");
            StorageNodeAdapter finalNode = loadBalancer.selectNode(finalNodes, objectKey, "test_pool");
            
            if (!newNode_.getNodeId().equals(finalNode.getNodeId())) {
                migratedObjectsAfterRemoval++;
            }
        }
        
        double migrationRateAfterRemoval = (double) migratedObjectsAfterRemoval / testObjects.size() * 100;
        System.out.printf("移除节点后，需要迁移的对象数量: %d (%.2f%%)\n", 
                         migratedObjectsAfterRemoval, migrationRateAfterRemoval);
        
        // 显示最终分布
        loadBalancer.printDistribution(finalNodes, testObjects);
    }

    /**
     * 计算标准差
     */
    private static double calculateStandardDeviation(Collection<Integer> values) {
        double mean = values.stream().mapToInt(Integer::intValue).average().orElse(0.0);
        
        double variance = values.stream()
                .mapToDouble(value -> Math.pow(value - mean, 2))
                .average()
                .orElse(0.0);
        
        return Math.sqrt(variance);
    }

    /**
     * 比较传统一致性哈希和虚拟节点一致性哈希
     */
    public static void compareHashAlgorithms() {
        System.out.println("\n--- 算法对比 ---");
        
        // 创建测试数据
        List<String> testObjects = generateTestObjects(1000);
        
        // 创建独立的集群管理器用于对比
        Vertx vertx = Vertx.vertx();
        ClusterManager clusterManager = new ClusterManager(vertx);
        
        // 创建传统节点（用于对比）
        List<StorageNodeAdapter> nodes = Arrays.asList(
                clusterManager.createAndAddNodeSync("node1", "192.168.1.10", 8080),
                clusterManager.createAndAddNodeSync("node2", "192.168.1.11", 8080),
                clusterManager.createAndAddNodeSync("node3", "192.168.1.12", 8080)
        );
        
        // 为节点添加存储池
        for (StorageNodeAdapter node : nodes) {
            node.addPool("test_pool", "MEMORY");
        }
        
        // 传统一致性哈希（简化版本）
        Map<String, Integer> traditionalDistribution = new HashMap<>();
        for (StorageNodeAdapter node : nodes) {
            traditionalDistribution.put(node.getNodeId(), 0);
        }
        
        for (String objectKey : testObjects) {
            int hash = objectKey.hashCode();
            int index = Math.abs(hash) % nodes.size();
            StorageNodeAdapter selectedNode = nodes.get(index);
            traditionalDistribution.put(selectedNode.getNodeId(), 
                                      traditionalDistribution.get(selectedNode.getNodeId()) + 1);
        }
        
        // 虚拟节点一致性哈希
        LoadBalancer loadBalancer = new LoadBalancer();
        Map<String, Integer> virtualNodeDistribution = loadBalancer.getNodeDistribution(nodes, testObjects);
        
        // 计算标准差
        double traditionalStdDev = calculateStandardDeviation(traditionalDistribution.values());
        double virtualNodeStdDev = calculateStandardDeviation(virtualNodeDistribution.values());
        
        System.out.println("传统一致性哈希标准差: " + String.format("%.2f", traditionalStdDev));
        System.out.println("虚拟节点一致性哈希标准差: " + String.format("%.2f", virtualNodeStdDev));
        System.out.println("改进比例: " + String.format("%.1f", 
                         (traditionalStdDev - virtualNodeStdDev) / traditionalStdDev * 100) + "%");
        
        // 显示分布对比
        System.out.println("\n传统一致性哈希分布:");
        for (Map.Entry<String, Integer> entry : traditionalDistribution.entrySet()) {
            double percentage = (double) entry.getValue() / testObjects.size() * 100;
            System.out.printf("  %s: %d (%.1f%%)\n", entry.getKey(), entry.getValue(), percentage);
        }
        
        System.out.println("\n虚拟节点一致性哈希分布:");
        for (Map.Entry<String, Integer> entry : virtualNodeDistribution.entrySet()) {
            double percentage = (double) entry.getValue() / testObjects.size() * 100;
            System.out.printf("  %s: %d (%.1f%%)\n", entry.getKey(), entry.getValue(), percentage);
        }
        
        // 清理资源
        clusterManager.close();
        vertx.close();
    }
} 