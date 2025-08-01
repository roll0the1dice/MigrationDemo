package org.example;

import io.vertx.core.Vertx;
import java.util.*;
import java.util.concurrent.CompletableFuture;

/**
 * 智能路由演示
 * 展示本地调用和远程调用的自动选择
 */
public class SmartRoutingDemo {

    public static void main(String[] args) {
        System.out.println("=== 智能路由演示 ===\n");

        // 1. 创建Vertx实例
        Vertx vertx = Vertx.vertx();
        
        // 2. 创建集群管理器
        ClusterManager clusterManager = new ClusterManager(vertx);

        // 3. 创建多个节点
        StorageNodeAdapter node1 = clusterManager.createAndAddNodeSync("node1", "192.168.1.10", 8080);
        StorageNodeAdapter node2 = clusterManager.createAndAddNodeSync("node2", "192.168.1.11", 8080);
        StorageNodeAdapter node3 = clusterManager.createAndAddNodeSync("node3", "192.168.1.12", 8080);

        // 4. 为节点添加存储池
        addPoolsToNodes(node1, node2, node3);

        // 5. 演示智能路由
        demonstrateSmartRouting(node1, node2, node3);

        // 6. 等待操作完成
        try {
            Thread.sleep(3000);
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
            node.addPool("test_pool", "MEMORY");
        }
        System.out.println();
    }

    /**
     * 演示智能路由功能
     */
    private static void demonstrateSmartRouting(StorageNodeAdapter node1, StorageNodeAdapter node2, StorageNodeAdapter node3) {
        System.out.println("--- 智能路由演示 ---");

        // 演示1: 本地调用（node1调用自己的方法）
        System.out.println("演示1: node1调用自己的方法（本地调用）");
        node1.writeObjectAsync("node1", "test_pool", "local_object_1", "本地对象1".getBytes())
            .thenAccept(success -> {
                if (success) {
                    System.out.println("✓ node1本地写入成功");
                } else {
                    System.err.println("✗ node1本地写入失败");
                }
            });

        // 演示2: 远程调用（node1调用node2的方法）
        System.out.println("演示2: node1调用node2的方法（远程调用）");
        node1.writeObjectAsync("node2", "test_pool", "remote_object_1", "远程对象1".getBytes())
            .thenAccept(success -> {
                if (success) {
                    System.out.println("✓ node1远程写入到node2成功");
                } else {
                    System.err.println("✗ node1远程写入到node2失败");
                }
            });

        // 演示3: 跨节点读取
        System.out.println("演示3: node3读取node1写入的对象（跨节点读取）");
        node3.readObjectAsync("node1", "test_pool", "local_object_1")
            .thenAccept(data -> {
                System.out.println("✓ node3成功读取node1的对象: " + new String(data));
            })
            .exceptionally(throwable -> {
                System.err.println("✗ node3读取node1的对象失败: " + throwable.getMessage());
                return null;
            });

        // 演示4: 健康检查
        System.out.println("演示4: 跨节点健康检查");
        List<CompletableFuture<Boolean>> healthChecks = Arrays.asList(
            node1.isHealthyAsync("node1"),  // 本地健康检查
            node1.isHealthyAsync("node2"),  // 远程健康检查
            node1.isHealthyAsync("node3")   // 远程健康检查
        );

        CompletableFuture.allOf(healthChecks.toArray(new CompletableFuture[0]))
            .thenRun(() -> {
                System.out.println("健康检查结果:");
                System.out.println("  node1 (本地): " + healthChecks.get(0).join());
                System.out.println("  node2 (远程): " + healthChecks.get(1).join());
                System.out.println("  node3 (远程): " + healthChecks.get(2).join());
            });

        // 演示5: 池信息获取
        System.out.println("演示5: 跨节点获取池信息");
        node2.getPoolInfoAsync("node1")
            .thenAccept(poolInfoList -> {
                System.out.println("✓ node2成功获取node1的池信息:");
                for (PoolInfo info : poolInfoList) {
                    System.out.println("  池: " + info.getPoolId() + " (类型: " + info.getPoolType() + ", 对象数: " + info.getObjectCount() + ")");
                }
            })
            .exceptionally(throwable -> {
                System.err.println("✗ node2获取node1的池信息失败: " + throwable.getMessage());
                return null;
            });

        // 演示6: 删除操作
        System.out.println("演示6: 跨节点删除操作");
        node3.deleteObjectAsync("node1", "test_pool", "local_object_1")
            .thenAccept(success -> {
                if (success) {
                    System.out.println("✓ node3成功删除node1的对象");
                } else {
                    System.err.println("✗ node3删除node1的对象失败");
                }
            });
    }
} 