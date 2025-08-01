//package org.example;
//
//import java.util.*;
//
///**
// * 一致性哈希算法测试 - 验证对象自动分配效果
// */
//public class ConsistentHashTest {
//
//    public static void main(String[] args) {
//        System.out.println("=== 一致性哈希对象分配测试 ===\n");
//
//        // 1. 创建集群管理器
//        ClusterManager clusterManager = new ClusterManager();
//
//        // 2. 创建多个存储节点
//        StorageNode node1 = new StorageNode("node1", "192.168.1.10", 8080);
//        StorageNode node2 = new StorageNode("node2", "192.168.1.11", 8080);
//        StorageNode node3 = new StorageNode("node3", "192.168.1.12", 8080);
//
//        // 3. 为每个节点添加物理存储池
//        node1.addPool(new MemoryStoragePool("memory_pool_1"));
//        node2.addPool(new MemoryStoragePool("memory_pool_1"));
//        node3.addPool(new MemoryStoragePool("memory_pool_1"));
//
//        // 4. 将节点添加到集群
//        clusterManager.addNode(node1);
//        clusterManager.addNode(node2);
//        clusterManager.addNode(node3);
//
//        // 5. 创建分布式存储池
//        DistributedStoragePool pool = new DistributedStoragePool("memory_pool_1", clusterManager);
//
//        // 6. 测试对象自动分配
//        testObjectAllocation(pool, clusterManager);
//
//        System.out.println("=== 测试完成 ===");
//    }
//
//    /**
//     * 测试对象自动分配
//     */
//    private static void testObjectAllocation(DistributedStoragePool pool, ClusterManager clusterManager) {
//        System.out.println("--- 测试对象自动分配 ---");
//
//        // 生成测试对象
//        List<String> testObjects = Arrays.asList(
//            "user_profile_001", "user_profile_002", "user_profile_003",
//            "document_001", "document_002", "document_003",
//            "image_001", "image_002", "image_003",
//            "video_001", "video_002", "video_003"
//        );
//
//        // 记录每个对象分配到哪个节点
//        Map<String, String> objectNodeMapping = new HashMap<>();
//        Map<String, Integer> nodeObjectCount = new HashMap<>();
//
//        // 初始化节点计数
//        for (StorageNode node : clusterManager.getHealthyNodes()) {
//            nodeObjectCount.put(node.getNodeId(), 0);
//        }
//
//        // 写入对象并记录分配结果
//        for (String objectKey : testObjects) {
//            String content = "测试内容_" + objectKey;
//            boolean success = pool.writeObject(objectKey, content.getBytes());
//
//            if (success) {
//                // 获取对象实际分配的节点
//                StorageNode allocatedNode = pool.getObjectNodeMapping(objectKey);
//                if (allocatedNode != null) {
//                    objectNodeMapping.put(objectKey, allocatedNode.getNodeId());
//                    nodeObjectCount.put(allocatedNode.getNodeId(),
//                                      nodeObjectCount.get(allocatedNode.getNodeId()) + 1);
//
//                    System.out.println("对象 " + objectKey + " 分配到节点: " + allocatedNode.getNodeId());
//                }
//            } else {
//                System.err.println("写入对象失败: " + objectKey);
//            }
//        }
//
//        // 显示分配统计
//        System.out.println("\n--- 分配统计 ---");
//        for (Map.Entry<String, Integer> entry : nodeObjectCount.entrySet()) {
//            double percentage = (double) entry.getValue() / testObjects.size() * 100;
//            System.out.printf("节点 %s: %d 个对象 (%.1f%%)\n",
//                            entry.getKey(), entry.getValue(), percentage);
//        }
//
//        // 验证一致性
//        System.out.println("\n--- 一致性验证 ---");
//        boolean isConsistent = true;
//        for (String objectKey : testObjects) {
//            // 再次写入相同对象，验证是否分配到相同节点
//            String content = "测试内容_" + objectKey;
//            pool.writeObject(objectKey, content.getBytes());
//
//            StorageNode allocatedNode = pool.getObjectNodeMapping(objectKey);
//            if (allocatedNode != null) {
//                String originalNode = objectNodeMapping.get(objectKey);
//                if (!allocatedNode.getNodeId().equals(originalNode)) {
//                    System.out.println("一致性验证失败: " + objectKey +
//                                     " 原来分配到 " + originalNode +
//                                     "，现在分配到 " + allocatedNode.getNodeId());
//                    isConsistent = false;
//                }
//            }
//        }
//
//        if (isConsistent) {
//            System.out.println("一致性验证通过: 相同对象总是分配到相同节点");
//        }
//
//        // 显示详细的对象分配
//        System.out.println("\n--- 详细对象分配 ---");
//        for (Map.Entry<String, String> entry : objectNodeMapping.entrySet()) {
//            System.out.println(entry.getKey() + " -> " + entry.getValue());
//        }
//    }
//}