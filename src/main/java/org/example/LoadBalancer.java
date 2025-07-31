package org.example;


import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * 负载均衡器
 */
public class LoadBalancer {
    private final Map<String, AtomicLong> nodeLoads;
    private final Random random;

    public LoadBalancer() {
        this.nodeLoads = new ConcurrentHashMap<>();
        this.random = new Random();
    }

    public StorageNode selectNode(Collection<StorageNode> nodes, String objectKey, String targetPoolId) {
        List<StorageNode> healthyNodes = nodes.stream()
                .filter(StorageNode::isHealthy)
                .filter(node -> node.getPool(targetPoolId) != null)
                .collect(Collectors.toList());

        if (healthyNodes.isEmpty()) {
            throw new RuntimeException("没有可用的健康节点");
        }

        // 基于一致性哈希的节点选择
        return selectNodeByConsistentHash(healthyNodes, objectKey);
    }

    private StorageNode selectNodeByConsistentHash(List<StorageNode> nodes, String objectKey) {
        // 简化的一致性哈希实现
        int hash = objectKey.hashCode();
        int index = Math.abs(hash) % nodes.size();
        return nodes.get(index);
    }

    public void updateNodeLoad(String nodeId, long load) {
        nodeLoads.computeIfAbsent(nodeId, k -> new AtomicLong(0)).set(load);
    }
}