package org.example;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * 负载均衡器 - 使用虚拟节点的一致性哈希算法
 */
public class LoadBalancer {
    private final Map<String, AtomicLong> nodeLoads;
    private final Random random;
    
    // 一致性哈希环
    private final ConcurrentSkipListMap<Integer, StorageNodeAdapter> hashRing;
    // 虚拟节点数量: 从150个增加到500个虚拟节点，大幅改善负载分布均匀性
    private static final int VIRTUAL_NODE_COUNT = 100; // 减少虚拟节点数量，避免哈希冲突
    // 虚拟节点前缀
    private static final String VIRTUAL_NODE_PREFIX = "VN_";

    public LoadBalancer() {
        this.nodeLoads = new ConcurrentHashMap<>();
        this.random = new Random();
        this.hashRing = new ConcurrentSkipListMap<>();
    }

    public StorageNodeAdapter selectNode(Collection<StorageNodeAdapter> nodes, String objectKey, String targetPoolId) {
//        System.out.println("LoadBalancer.selectNode - 输入节点数: " + nodes.size());
//        System.out.println("LoadBalancer.selectNode - 目标存储池: " + targetPoolId);
        
        List<StorageNodeAdapter> healthyNodes = nodes.stream()
                .filter(node -> {
                    boolean isHealthy = node.isHealthy();
                    if (!isHealthy) {
                        System.out.println("节点 " + node.getNodeId() + " 不健康");
                    }
                    return isHealthy;
                })
                .filter(node -> {
                    boolean hasPool = node.getPool(targetPoolId) != null;
                    if (!hasPool) {
                        System.out.println("节点 " + node.getNodeId() + " 没有存储池 " + targetPoolId);
                    }
                    return hasPool;
                })
                .collect(Collectors.toList());

        // System.out.println("LoadBalancer.selectNode - 符合条件的节点数: " + healthyNodes.size());

        if (healthyNodes.isEmpty()) {
            throw new RuntimeException("没有可用的健康节点");
        }

        // 更新哈希环
        updateHashRing(healthyNodes);
        
        // 基于虚拟节点一致性哈希的节点选择
        StorageNodeAdapter selectedNode = selectNodeByVirtualNodeConsistentHash(objectKey);
        
        if (selectedNode == null) {
            System.err.println("错误: 无法通过一致性哈希选择节点，使用第一个可用节点");
            return healthyNodes.get(0);
        }
        
        return selectedNode;
    }

    /**
     * 更新一致性哈希环，在哈希环上插入虚拟节点。
     */
    private void updateHashRing(List<StorageNodeAdapter> nodes) {
        hashRing.clear();
        
        for (StorageNodeAdapter node : nodes) {
            // 跳过null节点
            if (node == null) {
                System.err.println("警告: 跳过null节点");
                continue;
            }
            
            // 检查nodeId是否为null
            String nodeId = node.getNodeId();
            if (nodeId == null) {
                System.err.println("警告: 跳过nodeId为null的节点");
                continue;
            }
            
            // 为每个物理节点创建多个虚拟节点
            for (int i = 0; i < VIRTUAL_NODE_COUNT; i++) {
                String virtualNodeName = VIRTUAL_NODE_PREFIX + nodeId + "_" + i;
                int hash = hash(virtualNodeName);
                
                // 检查哈希冲突
                if (hashRing.containsKey(hash)) {
                    //System.err.println("警告: 检测到哈希冲突，跳过虚拟节点: " + virtualNodeName + " (哈希: " + hash + ")");
                    continue;
                }
                
                hashRing.put(hash, node);
            }
        }
        
//        System.out.println("哈希环已更新，包含 " + nodes.size() + " 个物理节点，" +
//                          (nodes.size() * VIRTUAL_NODE_COUNT) + " 个虚拟节点");
    }

    /**
     * 使用虚拟节点一致性哈希选择节点
     */
    private StorageNodeAdapter selectNodeByVirtualNodeConsistentHash(String objectKey) {
        // 检查哈希环是否为空
        if (hashRing.isEmpty()) {
            System.err.println("错误: 哈希环为空，无法选择节点");
            return null;
        }
        
        int hash = hash(objectKey);
        
        // 在哈希环上顺时针查找第一个虚拟节点
        Map.Entry<Integer, StorageNodeAdapter> entry = hashRing.ceilingEntry(hash);
        
        // 如果没找到，说明对象哈希值超过了环的最大值，选择环的第一个节点
        if (entry == null) {
            entry = hashRing.firstEntry();
        }
        
        StorageNodeAdapter selectedNode = entry.getValue();
//        System.out.println("一致性哈希选择节点: " + selectedNode.getNodeId() +
//                          " (对象: " + objectKey + ", 哈希: " + hash + ")");
        
        return selectedNode;
    }

    /**
     * 计算哈希值 - 使用FNV-1a哈希算法
     */
    private int hash(String key) {
        if (key == null) {
            System.err.println("警告: hash方法接收到null key");
            return 0; // 返回默认哈希值
        }
        
        final int FNV_32_INIT = 0x811c9dc5;
        final int FNV_32_PRIME = 0x01000193;
        
        int hash = FNV_32_INIT;
        for (int i = 0; i < key.length(); i++) {
            hash ^= key.charAt(i);
            hash *= FNV_32_PRIME;
        }
        return hash;
    }

    /**
     * 获取节点的负载分布统计
     */
    public Map<String, Integer> getNodeDistribution(Collection<StorageNodeAdapter> nodes, List<String> objectKeys) {
        Map<String, Integer> distribution = new HashMap<>();
        
        // 初始化分布统计
        for (StorageNodeAdapter node : nodes) {
            distribution.put(node.getNodeId(), 0);
        }
        
        // 更新哈希环
        List<StorageNodeAdapter> healthyNodes = new ArrayList<>(nodes);
        updateHashRing(healthyNodes);
        
        // 统计每个对象分配到哪个节点
        for (String objectKey : objectKeys) {
            StorageNodeAdapter selectedNode = selectNodeByVirtualNodeConsistentHash(objectKey);
            distribution.put(selectedNode.getNodeId(), distribution.get(selectedNode.getNodeId()) + 1);
        }
        
        return distribution;
    }

    /**
     * 打印负载分布统计
     */
    public void printDistribution(Collection<StorageNodeAdapter> nodes, List<String> objectKeys) {
        Map<String, Integer> distribution = getNodeDistribution(nodes, objectKeys);
        
        System.out.println("\n=== 虚拟节点一致性哈希负载分布 ===");
        for (Map.Entry<String, Integer> entry : distribution.entrySet()) {
            double percentage = (double) entry.getValue() / objectKeys.size() * 100;
            System.out.printf("节点 %s: %d 个对象 (%.2f%%)\n", 
                            entry.getKey(), entry.getValue(), percentage);
        }
        System.out.println("================================\n");
    }

    public void updateNodeLoad(String nodeId, long load) {
        nodeLoads.computeIfAbsent(nodeId, k -> new AtomicLong(0)).set(load);
    }


}