package org.example;

import java.util.*;

/**
 * 修复后的迁移DEMO
 */
public class FixedMigrationDemo {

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

        // 5. 创建分布式存储池
        FixedDistributedStoragePool sourcePool = new FixedDistributedStoragePool("memory_pool_1", clusterManager);
        FixedDistributedStoragePool targetPool = new FixedDistributedStoragePool("memory_pool_2", clusterManager);

        // 6. 在源池中写入测试数据
        setupTestData(sourcePool, node1, node2, node3);

        // 7. 显示集群信息
        displayClusterInfo(clusterManager);

        // 8. 创建迁移管理器并注册分布式池
        FixedComplexMigrationManager migrationManager = new FixedComplexMigrationManager(clusterManager);
        migrationManager.registerDistributedPool("memory_pool_1", sourcePool);
        migrationManager.registerDistributedPool("memory_pool_2", targetPool);

        // 9. 准备迁移对象
        List<ObjectMetadata> objects = Arrays.asList(
                new ObjectMetadata("object1.txt", 1024),
                new ObjectMetadata("object2.txt", 2048),
                new ObjectMetadata("object3.txt", 3072)
        );

        // 10. 创建并执行迁移任务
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
                            FixedComplexMigrationTask task = (FixedComplexMigrationTask) job.getTask();
                            ObjectKeyMappingManager keyMappingManager = task.getKeyMappingManager();

                            // 验证迁移结果
                            FixedMigrationVerification.verifyMigrationResult(sourcePool, targetPool, objects, keyMappingManager);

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

    private static void setupTestData(FixedDistributedStoragePool pool,
                                      StorageNode... nodes) {
        try {
            // 在不同节点上写入元数据
            //  metadata -- Node
            pool.setObjectNodeMapping("object1.txt", nodes[0]);
            pool.setObjectNodeMapping("object2.txt", nodes[1]);
            pool.setObjectNodeMapping("object3.txt", nodes[2]);
            pool.setObjectNodeMapping("object4.txt", nodes[0]);
            pool.setObjectNodeMapping("object5.txt", nodes[1]);

            // 写入数据
            // 实际数据落盘
            pool.writeObject("object1.txt", "节点1上的对象1内容".getBytes());
            pool.writeObject("object2.txt", "节点2上的对象2内容".getBytes());
            pool.writeObject("object3.txt", "节点3上的对象3内容".getBytes());
            pool.writeObject("object4.txt", "节点1上的对象4内容".getBytes());
            pool.writeObject("object5.txt", "节点2上的对象5内容".getBytes());

        } catch (Exception e) {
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