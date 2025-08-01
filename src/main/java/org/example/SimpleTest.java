package org.example;

import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;

/**
 * 简单测试类，验证NodeStatus类型问题
 */
public class SimpleTest {

    public static void main(String[] args) {
        System.out.println("=== 简单测试 ===\n");

        // 1. 创建Vertx实例
        Vertx vertx = Vertx.vertx();
        
        // 2. 创建集群管理器
        ClusterManager clusterManager = new ClusterManager(vertx);

        // 3. 创建节点
        StorageNodeAdapter node = clusterManager.createAndAddNodeSync("test_node", "192.168.1.100", 8080);

        // 4. 测试状态获取
        System.out.println("节点ID: " + node.getNodeId());
        System.out.println("节点状态: " + node.getStatus().toString());
        System.out.println("节点健康: " + node.isHealthy());

        // 5. 测试集群统计
        JsonObject stats = clusterManager.getClusterStatistics();
        System.out.println("集群统计: " + stats.encodePrettily());

        // 6. 清理
        clusterManager.close();
        vertx.close();

        System.out.println("=== 测试完成 ===");
    }
} 