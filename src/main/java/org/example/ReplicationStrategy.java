package org.example;

import java.util.ArrayList;
import java.util.List;

/**
 * 复制策略
 */
public class ReplicationStrategy {
    private final int replicationFactor;

    public ReplicationStrategy() {
        this.replicationFactor = 3; // 默认3副本
    }

    public void replicate(String objectKey, byte[] data, StorageNode primaryNode,
                          ClusterManager clusterManager, String poolId) {
        List<StorageNode> healthyNodes = clusterManager.getHealthyNodes();
        List<StorageNode> replicaNodes = selectReplicaNodes(primaryNode, healthyNodes);

        for (StorageNode replicaNode : replicaNodes) {
            try {
                StoragePool pool = replicaNode.getPool(poolId);
                if (pool != null) {
                    pool.writeObject(objectKey + "_replica", data);
                }
            } catch (Exception e) {
                System.err.println("复制失败: " + replicaNode.getNodeId() + ", 对象: " + objectKey);
            }
        }
    }

    private List<StorageNode> selectReplicaNodes(StorageNode primaryNode, List<StorageNode> allNodes) {
        List<StorageNode> replicaNodes = new ArrayList<>();
        List<StorageNode> availableNodes = allNodes.stream()
                .filter(node -> !node.getNodeId().equals(primaryNode.getNodeId()))
                .collect(ArrayList::new, ArrayList::add, ArrayList::addAll);

        int replicaCount = Math.min(replicationFactor - 1, availableNodes.size());
        for (int i = 0; i < replicaCount; i++) {
            replicaNodes.add(availableNodes.get(i));
        }

        return replicaNodes;
    }
}
