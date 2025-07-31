package org.example;

import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.Arrays;

/**
 * 集群管理器 - 支持Verticle-based节点
 */
public class ClusterManager {
    private final Map<String, StorageNodeAdapter> nodes;
    private final Map<String, List<String>> nodeGroups; // 节点分组
    private final LoadBalancer loadBalancer;
    private final Vertx vertx;

    public ClusterManager(Vertx vertx) {
        this.vertx = vertx;
        this.nodes = new ConcurrentHashMap<>();
        this.nodeGroups = new ConcurrentHashMap<>();
        this.loadBalancer = new LoadBalancer();
    }

    public ClusterManager() {
        this(Vertx.vertx());
    }

    public void addNode(StorageNodeAdapter node) {
        nodes.put(node.getNodeId(), node);
    }

    /**
     * 创建并添加Verticle-based节点
     */
    public StorageNodeAdapter createAndAddNode(String nodeId, String host, int port) {
        StorageNodeAdapter node = new StorageNodeAdapter(nodeId, host, port, vertx);
        node.setClusterManager(this);
        nodes.put(nodeId, node);
        return node;
    }

    /**
     * 创建并添加Verticle-based节点，等待部署完成
     */
    public StorageNodeAdapter createAndAddNodeSync(String nodeId, String host, int port) {
        StorageNodeAdapter node = new StorageNodeAdapter(nodeId, host, port, vertx);
        node.setClusterManager(this);
        
        // 等待部署完成
        while (!node.isDeployed()) {
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("等待节点部署时被中断", e);
            }
        }
        
        nodes.put(nodeId, node);
        return node;
    }

    public void removeNode(String nodeId) {
        nodes.remove(nodeId);
    }

    public StorageNodeAdapter getNode(String nodeId) {
        return nodes.get(nodeId);
    }

    public List<StorageNodeAdapter> getHealthyNodes() {
        return nodes.values().stream()
                .filter(StorageNodeAdapter::isHealthy)
                .collect(Collectors.toList());
    }

    public StorageNodeAdapter selectNodeForMigration(String objectKey, String targetPoolId, List<StorageNodeAdapter> excludeNodes) {
//        System.out.println("ClusterManager.selectNodeForMigration - 对象Key: " + objectKey);
//        System.out.println("ClusterManager.selectNodeForMigration - 目标存储池: " + targetPoolId);
//        System.out.println("ClusterManager.selectNodeForMigration - 总节点数: " + nodes.size());
        
        if (excludeNodes == null || excludeNodes.isEmpty()) {
            //System.out.println("ClusterManager.selectNodeForMigration - 没有排除节点");
            StorageNodeAdapter selectedNode = loadBalancer.selectNode(nodes.values(), objectKey, targetPoolId);
//            System.out.println("ClusterManager.selectNodeForMigration - 选择节点: " +
//                             (selectedNode != null ? selectedNode.getNodeId() : "null"));
            return selectedNode;
        }
        
        List<String> excludeNodeIds = excludeNodes.stream()
                .map(StorageNodeAdapter::getNodeId)
                .collect(Collectors.toList());
        
        //System.out.println("ClusterManager.selectNodeForMigration - 排除节点: " + excludeNodeIds);
        
        List<StorageNodeAdapter> availableNodes = nodes.values().stream()
                .filter(node -> !excludeNodeIds.contains(node.getNodeId()))
                .collect(Collectors.toList());

        //System.out.println("ClusterManager.selectNodeForMigration - 可用节点数: " + availableNodes.size());

        if (availableNodes.isEmpty()) {
            System.err.println("ClusterManager.selectNodeForMigration - 没有可用的目标节点进行迁移");
            throw new RuntimeException("没有可用的目标节点进行迁移");
        }

        StorageNodeAdapter selectedNode = loadBalancer.selectNode(availableNodes, objectKey, targetPoolId);
//        System.out.println("ClusterManager.selectNodeForMigration - 选择节点: " +
//                         (selectedNode != null ? selectedNode.getNodeId() : "null"));
        return selectedNode;
    }

    public LoadBalancer getLoadBalancer() {
        return loadBalancer;
    }

    public void createNodeGroup(String groupId, List<String> nodeIds) {
        nodeGroups.put(groupId, new ArrayList<>(nodeIds));
    }

    /**
     * 获取集群统计信息
     */
    public JsonObject getClusterStatistics() {
        JsonObject stats = new JsonObject();
        stats.put("totalNodes", nodes.size());
        stats.put("healthyNodes", getHealthyNodes().size());
        
        List<JsonObject> nodeStats = new ArrayList<>();
        for (StorageNodeAdapter node : nodes.values()) {
            JsonObject nodeStat = new JsonObject()
                .put("nodeId", node.getNodeId())
                .put("host", node.getHost())
                .put("port", node.getPort())
                .put("healthy", node.isHealthy())
                .put("status", node.getStatus().toString());
            nodeStats.add(nodeStat);
        }
        stats.put("nodes", nodeStats);
        
        return stats;
    }

    /**
     * 关闭集群管理器
     */
    public void close() {
        if (vertx != null) {
            vertx.close();
        }
    }
}