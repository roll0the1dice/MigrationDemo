//package org.example;
//
//import java.util.ArrayList;
//import java.util.HashMap;
//import java.util.List;
//import java.util.Map;
//
//public class TestConsistencyHashDemo {
//    /**
//     * 测试虚拟节点一致性哈希算法
//     */
//    private static void testVirtualNodeConsistentHash(ClusterManager clusterManager) {
//        System.out.println("\n=== 测试虚拟节点一致性哈希算法 ===");
//
//        LoadBalancer loadBalancer = new LoadBalancer();
//        List<StorageNode> nodes = clusterManager.getHealthyNodes();
//
//        // 生成测试对象列表
//        List<String> testObjects = generateTestObjects(1000);
//
//        // 测试负载分布
//        loadBalancer.printDistribution(nodes, testObjects);
//
//        // 测试节点选择的一致性
//        testConsistency(loadBalancer, nodes, testObjects);
//
//        System.out.println("=== 虚拟节点一致性哈希测试完成 ===\n");
//    }
//
//    /**
//     * 生成测试对象列表
//     */
//    private static List<String> generateTestObjects(int count) {
//        List<String> objects = new ArrayList<>();
//        for (int i = 0; i < count; i++) {
//            objects.add("test_object_" + i + "_" + System.currentTimeMillis());
//        }
//        return objects;
//    }
//
//    /**
//     * 测试一致性哈希的一致性
//     */
//    private static void testConsistency(LoadBalancer loadBalancer, List<StorageNode> nodes, List<String> testObjects) {
//        System.out.println("测试一致性哈希的一致性...");
//
//        // 记录第一次的对象分布
//        Map<String, String> firstDistribution = new HashMap<>();
//        for (String objectKey : testObjects.subList(0, 10)) { // 测试前10个对象
//            StorageNode selectedNode = loadBalancer.selectNode(nodes, objectKey, "memory_pool_1");
//            firstDistribution.put(objectKey, selectedNode.getNodeId());
//        }
//
//        // 再次选择相同的对象，验证一致性
//        boolean isConsistent = true;
//        for (String objectKey : firstDistribution.keySet()) {
//            StorageNode selectedNode = loadBalancer.selectNode(nodes, objectKey, "memory_pool_1");
//            if (!selectedNode.getNodeId().equals(firstDistribution.get(objectKey))) {
//                isConsistent = false;
//                System.out.println("一致性测试失败: " + objectKey +
//                        " 第一次分配到 " + firstDistribution.get(objectKey) +
//                        "，第二次分配到 " + selectedNode.getNodeId());
//            }
//        }
//
//        if (isConsistent) {
//            System.out.println("一致性测试通过: 相同对象总是分配到相同节点");
//        }
//    }
//
//    public static void main(String[] args) {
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
//        node1.addPool(new MemoryStoragePool("memory_pool_2"));
//
//        node2.addPool(new MemoryStoragePool("memory_pool_1"));
//        node2.addPool(new MemoryStoragePool("memory_pool_2"));
//
//        node3.addPool(new MemoryStoragePool("memory_pool_1"));
//        node3.addPool(new MemoryStoragePool("memory_pool_2"));
//
//        // 4. 将节点添加到集群
//        clusterManager.addNode(node1);
//        clusterManager.addNode(node2);
//        clusterManager.addNode(node3);
//
//        // 5. 测试虚拟节点一致性哈希算法
//        testVirtualNodeConsistentHash(clusterManager);
//    }
//}
