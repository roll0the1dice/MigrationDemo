package org.example;

import java.util.*;

/**
 * 修复后的迁移DEMO - 包含虚拟节点一致性哈希测试
 */
public class MigrationDemo {

    public static void main(String[] args) {
        // 1. 创建集群管理器
        ClusterManager clusterManager = new ClusterManager();

        // 2. 创建多个存储节点
        StorageNode node1 = new StorageNode("node1", "192.168.1.10", 8080);
        StorageNode node2 = new StorageNode("node2", "192.168.1.11", 8080);
        StorageNode node3 = new StorageNode("node3", "192.168.1.12", 8080);

        // 3. 为每个节点添加物理存储池
        node1.addPool(new MemoryStoragePool("memory_pool_1"));
        node1.addPool(new MemoryStoragePool("memory_pool_2"));

        node2.addPool(new MemoryStoragePool("memory_pool_1"));
        node2.addPool(new MemoryStoragePool("memory_pool_2"));

        node3.addPool(new MemoryStoragePool("memory_pool_1"));
        node3.addPool(new MemoryStoragePool("memory_pool_2"));

        // 4. 将节点添加到集群
        clusterManager.addNode(node1);
        clusterManager.addNode(node2);
        clusterManager.addNode(node3);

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

        for (StorageNode node : clusterManager.getHealthyNodes()) {
            System.out.println("节点: " + node.getNodeId() + " (" + node.getHost() + ":" + node.getPort() + ")");
            System.out.println("  状态: " + node.getStatus());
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

    // setupTestData 和 displayClusterInfo 方法保持不变...
}