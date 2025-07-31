package org.example;

import io.vertx.core.Vertx;

import java.util.*;

/**
 * 修复后的迁移DEMO - 包含虚拟节点一致性哈希测试和Verticle-based节点
 */
public class MigrationDemo {

    public static void main(String[] args) {
        // 1. 创建Vertx实例
        Vertx vertx = Vertx.vertx();
        
        // 2. 创建集群管理器
        ClusterManager clusterManager = new ClusterManager(vertx);

        // 3. 创建多个Verticle-based存储节点
        StorageNodeAdapter node1 = clusterManager.createAndAddNodeSync("node1", "192.168.1.10", 8080);
        StorageNodeAdapter node2 = clusterManager.createAndAddNodeSync("node2", "192.168.1.11", 8080);
        StorageNodeAdapter node3 = clusterManager.createAndAddNodeSync("node3", "192.168.1.12", 8080);

        // 4. 为每个节点添加物理存储池
        node1.addPool("memory_pool_1", "MEMORY");
        node1.addPool("memory_pool_2", "MEMORY");

        node2.addPool("memory_pool_1", "MEMORY");
        node2.addPool("memory_pool_2", "MEMORY");

        node3.addPool("memory_pool_1", "MEMORY");
        node3.addPool("memory_pool_2", "MEMORY");

        // 6. 创建分布式存储池
        DistributedStoragePool sourcePool = new DistributedStoragePool("memory_pool_1", clusterManager);
        DistributedStoragePool targetPool = new DistributedStoragePool("memory_pool_2", clusterManager);

        // 7. 在源池中写入测试数据
        setupTestData(sourcePool);

        // 8. 显示集群信息
        displayClusterInfo(clusterManager);

        // 9. 创建迁移管理器并注册分布式池
        ComplexMigrationManager migrationManager = new ComplexMigrationManager(clusterManager);
        migrationManager.registerDistributedPool("memory_pool_1", sourcePool);
        migrationManager.registerDistributedPool("memory_pool_2", targetPool);

        // 10. 准备迁移对象
        List<ObjectMetadata> objects = Arrays.asList(
                new ObjectMetadata("object1.txt", 1024),
                new ObjectMetadata("object2.txt", 2048),
                new ObjectMetadata("object3.txt", 3072)
        );

        // 11. 创建并执行迁移任务
        String jobId = "migration_job_" + System.currentTimeMillis();
        MigrationJob job = migrationManager.createMigrationJob(jobId, "memory_pool_1", "memory_pool_2", objects);

        migrationManager.executeMigration(jobId)
                .subscribe(
                        result -> {
                            System.out.println("迁移完成!");
                            System.out.println("结果: " + result);

                            // 打印映射关系用于调试
                            sourcePool.printAllMappings();
                            targetPool.printAllMappings();

                            // 获取Key映射管理器
                            ComplexMigrationTask task = (ComplexMigrationTask) job.getTask();
                            ObjectKeyMappingManager keyMappingManager = task.getKeyMappingManager();

                            // 验证迁移结果
                            MigrationVerification.verifyMigrationResult(sourcePool, targetPool, objects, keyMappingManager);

                            // 显示迁移后的集群信息
                            displayClusterInfo(clusterManager);
                        },
                        error -> {
                            System.err.println("迁移失败: " + error.getMessage());
                            error.printStackTrace();
                        }
                );

        // 等待迁移完成
        try {
            Thread.sleep(3000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            // 清理资源
            clusterManager.close();
            vertx.close();
        }
    }

    /**
     * 测试虚拟节点一致性哈希算法
     */
    private static void testVirtualNodeConsistentHash(ClusterManager clusterManager) {
        System.out.println("\n=== 测试虚拟节点一致性哈希算法 ===");
        
        LoadBalancer loadBalancer = new LoadBalancer();
        List<StorageNodeAdapter> nodes = clusterManager.getHealthyNodes();
        
        // 生成测试对象列表
        List<String> testObjects = generateTestObjects(1000);
        
        // 测试负载分布
        loadBalancer.printDistribution(nodes, testObjects);
        
        // 测试节点选择的一致性
        testConsistency(loadBalancer, nodes, testObjects);
        
        System.out.println("=== 虚拟节点一致性哈希测试完成 ===\n");
    }

    /**
     * 生成测试对象列表
     */
    private static List<String> generateTestObjects(int count) {
        List<String> objects = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            objects.add("test_object_" + i + "_" + System.currentTimeMillis());
        }
        return objects;
    }

    /**
     * 测试一致性哈希的一致性
     */
    private static void testConsistency(LoadBalancer loadBalancer, List<StorageNodeAdapter> nodes, List<String> testObjects) {
        System.out.println("测试一致性哈希的一致性...");
        
        // 记录第一次的对象分布
        Map<String, String> firstDistribution = new HashMap<>();
        for (String objectKey : testObjects.subList(0, 10)) { // 测试前10个对象
            StorageNodeAdapter selectedNode = loadBalancer.selectNode(nodes, objectKey, "memory_pool_1");
            firstDistribution.put(objectKey, selectedNode.getNodeId());
        }
        
        // 再次选择相同的对象，验证一致性
        boolean isConsistent = true;
        for (String objectKey : firstDistribution.keySet()) {
            StorageNodeAdapter selectedNode = loadBalancer.selectNode(nodes, objectKey, "memory_pool_1");
            if (!selectedNode.getNodeId().equals(firstDistribution.get(objectKey))) {
                isConsistent = false;
                System.out.println("一致性测试失败: " + objectKey + 
                                 " 第一次分配到 " + firstDistribution.get(objectKey) + 
                                 "，第二次分配到 " + selectedNode.getNodeId());
            }
        }
        
        if (isConsistent) {
            System.out.println("一致性测试通过: 相同对象总是分配到相同节点");
        }
    }

    private static void setupTestData(DistributedStoragePool pool) {
        try {
            // 定义要写入的对象
            String[] objectKeys = {"object1.txt", "object2.txt", "object3.txt", "object4.txt", "object5.txt"};
            String[] objectContents = {
                "节点1上的对象1内容",
                "节点2上的对象2内容", 
                "节点3上的对象3内容",
                "节点1上的对象4内容",
                "节点2上的对象5内容"
            };

            // 通过一致性哈希自动选择节点并写入数据
            for (int i = 0; i < objectKeys.length; i++) {
                String objectKey = objectKeys[i];
                String content = objectContents[i];
                
                // 使用分布式存储池的writeObject方法，它会自动通过一致性哈希选择节点
                boolean success = pool.writeObject(objectKey, content.getBytes());
                
                if (success) {
                    System.out.println("成功写入对象: " + objectKey + " (内容: " + content + ")");
                } else {
                    System.err.println("写入对象失败: " + objectKey);
                }
            }

        } catch (Exception e) {
            System.err.println("设置测试数据时发生错误: " + e.getMessage());
            e.printStackTrace();
        }
    }

    /**
     * 显示集群信息
     */
    private static void displayClusterInfo(ClusterManager clusterManager) {
        System.out.println("\n=== 集群信息 ===");

        for (StorageNodeAdapter node : clusterManager.getHealthyNodes()) {
            System.out.println("节点: " + node.getNodeId() + " (" + node.getHost() + ":" + node.getPort() + ")");
            System.out.println("  状态: " + node.getStatus().toString());
            System.out.println("  健康: " + node.isHealthy());

            List<PoolInfo> poolInfoList = node.getPoolInfo();
            for (PoolInfo poolInfo : poolInfoList) {
                System.out.println("    池: " + poolInfo.getPoolId() +
                        " (类型: " + poolInfo.getPoolType() +
                        ", 对象数: " + poolInfo.getObjectCount() + ")");
            }
            System.out.println();
        }
    }
}