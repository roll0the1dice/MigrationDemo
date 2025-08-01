package org.example;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.eventbus.Message;
import io.vertx.core.json.JsonObject;
import io.vertx.core.shareddata.LocalMap;
import io.vertx.core.shareddata.SharedData;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 基于Vert.x的存储节点Verticle
 * 实现异步的存储节点功能
 */
public class StorageNodeVerticle extends AbstractVerticle {
    
    private final String nodeId;
    private final String host;
    private final int port;
    private final Map<String, StoragePool> pools;
    private final NodeHealth health;
    private NodeStatus status;
    
    // EventBus地址常量
    public static final String ADDRESS_PREFIX = "storage.node.";
    public static final String ADDRESS_WRITE_OBJECT = ".write.object";
    public static final String ADDRESS_READ_OBJECT = ".read.object";
    public static final String ADDRESS_DELETE_OBJECT = ".delete.object";
    public static final String ADDRESS_ADD_POOL = ".add.pool";
    public static final String ADDRESS_GET_POOL_INFO = ".get.pool.info";
    public static final String ADDRESS_HEALTH_CHECK = ".health.check";
    public static final String ADDRESS_GET_STATUS = ".get.status";

    public StorageNodeVerticle(String nodeId, String host, int port) {
        this.nodeId = nodeId;
        this.host = host;
        this.port = port;
        this.pools = new ConcurrentHashMap<>();
        this.health = new NodeHealth();
        this.status = NodeStatus.ONLINE;
    }

    @Override
    public void start(Promise<Void> startPromise) {
        System.out.println("启动存储节点Verticle: " + nodeId + " (" + host + ":" + port + ")");
        
        // 注册EventBus处理器
        registerEventBusHandlers();
        
        // 启动健康检查定时器
        startHealthCheckTimer();
        
        startPromise.complete();
    }

    @Override
    public void stop(Promise<Void> stopPromise) {
        System.out.println("停止存储节点Verticle: " + nodeId);
        stopPromise.complete();
    }

    /**
     * 注册EventBus消息处理器
     */
    private void registerEventBusHandlers() {
        String baseAddress = ADDRESS_PREFIX + nodeId;
        
        // 写入对象处理器
        vertx.eventBus().consumer(baseAddress + ADDRESS_WRITE_OBJECT, this::handleWriteObject);
        
        // 读取对象处理器
        vertx.eventBus().consumer(baseAddress + ADDRESS_READ_OBJECT, this::handleReadObject);
        
        // 删除对象处理器
        vertx.eventBus().consumer(baseAddress + ADDRESS_DELETE_OBJECT, this::handleDeleteObject);
        
        // 添加存储池处理器
        vertx.eventBus().consumer(baseAddress + ADDRESS_ADD_POOL, this::handleAddPool);
        
        // 获取池信息处理器
        vertx.eventBus().consumer(baseAddress + ADDRESS_GET_POOL_INFO, this::handleGetPoolInfo);
        
        // 健康检查处理器
        vertx.eventBus().consumer(baseAddress + ADDRESS_HEALTH_CHECK, this::handleHealthCheck);
        
        // 获取状态处理器
        vertx.eventBus().consumer(baseAddress + ADDRESS_GET_STATUS, this::handleGetStatus);
        
        System.out.println("已注册EventBus处理器，基础地址: " + baseAddress);
    }

    /**
     * 处理写入对象请求
     */
    private void handleWriteObject(Message<JsonObject> message) {
        JsonObject request = message.body();
        String poolId = request.getString("poolId");
        String objectKey = request.getString("objectKey");
        String dataBase64 = request.getString("data");
        
        try {
            StoragePool pool = pools.get(poolId);
            if (pool == null) {
                message.reply(new JsonObject()
                    .put("success", false)
                    .put("error", "存储池不存在: " + poolId));
                return;
            }
            
            // 解码Base64数据
            byte[] data = java.util.Base64.getDecoder().decode(dataBase64);
            boolean success = pool.writeObject(objectKey, data);
            
            JsonObject response = new JsonObject()
                .put("success", success)
                .put("nodeId", nodeId)
                .put("poolId", poolId)
                .put("objectKey", objectKey);
                
            if (!success) {
                response.put("error", "写入对象失败");
            }
            
            message.reply(response);
            
        } catch (Exception e) {
            message.reply(new JsonObject()
                .put("success", false)
                .put("error", "写入对象异常: " + e.getMessage()));
        }
    }

    /**
     * 处理读取对象请求
     */
    private void handleReadObject(Message<JsonObject> message) {
        JsonObject request = message.body();
        String poolId = request.getString("poolId");
        String objectKey = request.getString("objectKey");
        
        try {
            StoragePool pool = pools.get(poolId);
            if (pool == null) {
                message.reply(new JsonObject()
                    .put("success", false)
                    .put("error", "存储池不存在: " + poolId));
                return;
            }
            
            byte[] data = pool.readObject(objectKey);
            
            JsonObject response = new JsonObject()
                .put("success", true)
                .put("nodeId", nodeId)
                .put("poolId", poolId)
                .put("objectKey", objectKey)
                .put("data", java.util.Base64.getEncoder().encodeToString(data));
                
            message.reply(response);
            
        } catch (Exception e) {
            message.reply(new JsonObject()
                .put("success", false)
                .put("error", "读取对象异常: " + e.getMessage()));
        }
    }

    /**
     * 处理删除对象请求
     */
    private void handleDeleteObject(Message<JsonObject> message) {
        JsonObject request = message.body();
        String poolId = request.getString("poolId");
        String objectKey = request.getString("objectKey");
        
        try {
            StoragePool pool = pools.get(poolId);
            if (pool == null) {
                message.reply(new JsonObject()
                    .put("success", false)
                    .put("error", "存储池不存在: " + poolId));
                return;
            }
            
            boolean success = pool.deleteObject(objectKey);
            
            JsonObject response = new JsonObject()
                .put("success", success)
                .put("nodeId", nodeId)
                .put("poolId", poolId)
                .put("objectKey", objectKey);
                
            if (!success) {
                response.put("error", "删除对象失败");
            }
            
            message.reply(response);
            
        } catch (Exception e) {
            message.reply(new JsonObject()
                .put("success", false)
                .put("error", "删除对象异常: " + e.getMessage()));
        }
    }

    /**
     * 处理添加存储池请求
     */
    private void handleAddPool(Message<JsonObject> message) {
        JsonObject request = message.body();
        String poolId = request.getString("poolId");
        String poolType = request.getString("poolType", "MEMORY");
        
        try {
            StoragePool pool;
            if ("MEMORY".equals(poolType)) {
                pool = new MemoryStoragePool(poolId);
            } else {
                pool = new MemoryStoragePool(poolId); // 默认使用内存池
            }
            
            pools.put(poolId, pool);
            
            JsonObject response = new JsonObject()
                .put("success", true)
                .put("nodeId", nodeId)
                .put("poolId", poolId)
                .put("poolType", pool.getPoolType())
                .put("message", "存储池添加成功");
                
            message.reply(response);
            
            System.out.println("节点 " + nodeId + " 添加存储池: " + poolId + " (类型: " + pool.getPoolType() + ")");
            
        } catch (Exception e) {
            message.reply(new JsonObject()
                .put("success", false)
                .put("error", "添加存储池异常: " + e.getMessage()));
        }
    }

    /**
     * 处理获取池信息请求
     */
    private void handleGetPoolInfo(Message<JsonObject> message) {
        try {
            List<JsonObject> poolInfoList = new ArrayList<>();
            for (StoragePool pool : pools.values()) {
                JsonObject poolInfo = new JsonObject()
                    .put("poolId", pool.getPoolId())
                    .put("poolType", pool.getPoolType())
                    .put("objectCount", getPoolObjectCount(pool));
                poolInfoList.add(poolInfo);
            }
            
            JsonObject response = new JsonObject()
                .put("success", true)
                .put("nodeId", nodeId)
                .put("pools", poolInfoList);
                
            message.reply(response);
            
        } catch (Exception e) {
            message.reply(new JsonObject()
                .put("success", false)
                .put("error", "获取池信息异常: " + e.getMessage()));
        }
    }

    /**
     * 处理健康检查请求
     */
    private void handleHealthCheck(Message<JsonObject> message) {
        boolean isHealthy = health.isHealthy();
        
        JsonObject response = new JsonObject()
            .put("success", true)
            .put("nodeId", nodeId)
            .put("healthy", isHealthy)
            .put("status", status.name())
            .put("host", host)
            .put("port", port);
            
        message.reply(response);
    }

    /**
     * 处理获取状态请求
     */
    private void handleGetStatus(Message<JsonObject> message) {
        JsonObject response = new JsonObject()
            .put("success", true)
            .put("nodeId", nodeId)
            .put("status", status.name())
            .put("healthy", health.isHealthy())
            .put("host", host)
            .put("port", port)
            .put("poolCount", pools.size());
            
        message.reply(response);
    }

    /**
     * 启动健康检查定时器
     */
    private void startHealthCheckTimer() {
        vertx.setPeriodic(30000, timerId -> { // 每30秒检查一次
            health.updateHeartbeat();
            if (!health.isHealthy()) {
                status = NodeStatus.OFFLINE;
                System.out.println("节点 " + nodeId + " 健康检查失败，状态设置为离线");
            } else {
                status = NodeStatus.ONLINE;
            }
        });
    }

    /**
     * 获取池对象数量
     */
    private int getPoolObjectCount(StoragePool pool) {
        if (pool instanceof MemoryStoragePool) {
            return ((MemoryStoragePool) pool).getObjectCount();
        }
        return 0;
    }

    /**
     * 获取节点ID
     */
    public String getNodeId() {
        return nodeId;
    }

    /**
     * 获取主机地址
     */
    public String getHost() {
        return host;
    }

    /**
     * 获取端口
     */
    public int getPort() {
        return port;
    }

    /**
     * 获取节点状态
     */
    public NodeStatus getStatus() {
        return status;
    }

    /**
     * 检查节点是否健康
     */
    public boolean isHealthy() {
        return health.isHealthy();
    }

    /**
     * 获取存储池
     */
    public StoragePool getPool(String poolId) {
        return pools.get(poolId);
    }

    /**
     * 检查是否包含指定池
     */
    public boolean hasPool(String poolId) {
        return pools.containsKey(poolId);
    }

    /**
     * 获取所有池信息
     */
    public List<PoolInfo> getPoolInfo() {
        List<PoolInfo> poolInfoList = new ArrayList<>();
        for (StoragePool pool : pools.values()) {
            PoolInfo info = new PoolInfo();
            info.setPoolId(pool.getPoolId());
            info.setPoolType(pool.getPoolType());
            info.setObjectCount(getPoolObjectCount(pool));
            poolInfoList.add(info);
        }
        return poolInfoList;
    }

    /**
     * 直接添加存储池（用于本地调用）
     */
    public void addPoolDirect(StoragePool pool) {
        pools.put(pool.getPoolId(), pool);
//        System.out.println("节点 " + nodeId + " 直接添加存储池: " + pool.getPoolId() +
//                " (类型: " + pool.getPoolType() + ")");
    }

    /**
     * 直接获取存储池（用于本地调用）
     */
    public StoragePool getPoolDirect(String poolId) {
        return pools.get(poolId);
    }

    /**
     * 直接获取所有存储池（用于本地调用）
     */
    public Map<String, StoragePool> getPoolsDirect() {
        return new HashMap<>(pools);
    }

    /**
     * 直接健康检查（用于本地调用）
     */
    public boolean isHealthyDirect() {
        return health.isHealthy();
    }

    public enum NodeStatus {
        ONLINE, OFFLINE, MAINTENANCE, MIGRATING
    }
} 