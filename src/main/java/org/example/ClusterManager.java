package org.example;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * 集群管理器
 */
public class ClusterManager {
    private final Map<String, StorageNode> nodes;
    private final Map<String, List<String>> nodeGroups; // 节点分组
    private final LoadBalancer loadBalancer;

    public ClusterManager() {
        this.nodes = new ConcurrentHashMap<>();
        this.nodeGroups = new ConcurrentHashMap<>();
        this.loadBalancer = new LoadBalancer();
    }

    public void addNode(StorageNode node) {
        nodes.put(node.getNodeId(), node);
    }

    public void removeNode(String nodeId) {
        nodes.remove(nodeId);
    }

    public StorageNode getNode(String nodeId) {
        return nodes.get(nodeId);
    }

    public List<StorageNode> getHealthyNodes() {
        return nodes.values().stream()
                .filter(StorageNode::isHealthy)
                .collect(Collectors.toList());
    }

    public StorageNode selectNodeForMigration(String objectKey, String targetPoolId) {
        return loadBalancer.selectNode(nodes.values(), objectKey, targetPoolId);
    }

    public void createNodeGroup(String groupId, List<String> nodeIds) {
        nodeGroups.put(groupId, new ArrayList<>(nodeIds));
    }
}