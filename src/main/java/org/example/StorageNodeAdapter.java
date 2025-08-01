package org.example;

import io.vertx.core.Vertx;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.core.Future;
import io.vertx.core.Promise;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * 存储节点适配器
 * 提供同步接口来与Verticle-based的存储节点进行交互
 * 智能路由：本地节点直接调用，远程节点使用EventBus通信
 */
public class StorageNodeAdapter {
    
    private final String nodeId;
    private final String host;
    private final int port;
    private final Vertx vertx;
    private final StorageNodeVerticle verticle;
    private final Map<String, StoragePool> poolCache;
    private String deploymentId;
    private boolean isDeployed = false;
    
    // 集群管理器引用，用于判断节点是否在本地
    private ClusterManager clusterManager;
    
    public StorageNodeAdapter(String nodeId, String host, int port, Vertx vertx) {
        this.nodeId = nodeId;
        this.host = host;
        this.port = port;
        this.vertx = vertx;
        this.verticle = new StorageNodeVerticle(nodeId, host, port);
        this.poolCache = new ConcurrentHashMap<>();
        
        // 异步部署Verticle
        deployVerticle();
    }

    /**
     * 设置集群管理器引用
     */
    public void setClusterManager(ClusterManager clusterManager) {
        this.clusterManager = clusterManager;
    }

    /**
     * 判断目标节点是否在本地
     */
    private boolean isLocalNode(String targetNodeId) {
        return this.nodeId.equals(targetNodeId);
    }

    /**
     * 智能路由：根据目标节点选择调用方式
     */
    private <T> CompletableFuture<T> smartRoute(String targetNodeId, 
                                               Supplier<CompletableFuture<T>> localCall,
                                               Supplier<CompletableFuture<T>> remoteCall) {
        if (isLocalNode(targetNodeId)) {
            //System.out.println("本地调用: " + targetNodeId);
            return localCall.get();
        } else {
            //System.out.println("远程调用: " + targetNodeId + " (通过EventBus)");
            return remoteCall.get();
        }
    }

    /**
     * 部署Verticle
     */
    private void deployVerticle() {
        vertx.deployVerticle(verticle, deployResult -> {
            if (deployResult.succeeded()) {
                this.deploymentId = deployResult.result();
                this.isDeployed = true;
                System.out.println("存储节点Verticle部署成功: " + nodeId + " (部署ID: " + deploymentId + ")");
            } else {
                System.err.println("存储节点Verticle部署失败: " + nodeId + " - " + deployResult.cause().getMessage());
            }
        });
    }

    /**
     * 等待Verticle部署完成
     */
    private CompletableFuture<Void> waitForDeployment() {
        CompletableFuture<Void> future = new CompletableFuture<>();
        
        if (isDeployed) {
            future.complete(null);
        } else {
            // 轮询检查部署状态
            vertx.setPeriodic(100, timerId -> {
                if (isDeployed) {
                    vertx.cancelTimer(timerId);
                    future.complete(null);
                }
            });
            
            // 设置超时
            vertx.setTimer(5000, timeoutId -> {
                if (!future.isDone()) {
                    future.completeExceptionally(new RuntimeException("Verticle部署超时: " + nodeId));
                }
            });
        }
        
        return future;
    }

    /**
     * 添加物理存储池 - 智能路由
     */
    public CompletableFuture<Boolean> addPoolAsync(String targetNodeId, String poolId, String poolType) {
        return waitForDeployment().thenCompose(v -> 
            smartRoute(targetNodeId,
                // 本地调用
                () -> {
                    CompletableFuture<Boolean> future = new CompletableFuture<>();
                    try {
                        boolean success = addPoolDirect(poolId, poolType);
                        future.complete(success);
                    } catch (Exception e) {
                        future.completeExceptionally(e);
                    }
                    return future;
                },
                // 远程调用
                () -> {
                    CompletableFuture<Boolean> future = new CompletableFuture<>();
                    
                    JsonObject request = new JsonObject()
                        .put("poolId", poolId)
                        .put("poolType", poolType);
                        
                    String address = StorageNodeVerticle.ADDRESS_PREFIX + targetNodeId + StorageNodeVerticle.ADDRESS_ADD_POOL;
                    
                    vertx.eventBus().request(address, request, reply -> {
                        if (reply.succeeded()) {
                            JsonObject response = (JsonObject) reply.result().body();
                            boolean success = response.getBoolean("success", false);
                            future.complete(success);
                        } else {
                            future.completeExceptionally(reply.cause());
                        }
                    });
                    
                    return future;
                }
            )
        );
    }

    /**
     * 直接添加存储池到本地Verticle
     */
    private boolean addPoolDirect(String poolId, String poolType) {
        try {
            StoragePool pool;
            if ("MEMORY".equals(poolType)) {
                pool = new MemoryStoragePool(poolId);
            } else {
                pool = new MemoryStoragePool(poolId); // 默认使用内存池
            }
            
            // 直接添加到Verticle的pools中
            verticle.addPoolDirect(pool);
            
            // 缓存存储池
            poolCache.put(poolId, pool);
            
            System.out.println("节点 " + nodeId + " 直接添加存储池: " + poolId + " (类型: " + pool.getPoolType() + ")");
            return true;
            
        } catch (Exception e) {
            System.err.println("直接添加存储池失败: " + e.getMessage());
            return false;
        }
    }

    /**
     * 同步添加存储池
     */
    public void addPool(String poolId, String poolType) {
        try {
            addPoolAsync(nodeId, poolId, poolType).get();
        } catch (Exception e) {
            throw new RuntimeException("添加存储池失败", e);
        }
    }

    /**
     * 获取物理存储池
     */
    public StoragePool getPool(String poolId) {
        return poolCache.get(poolId);
    }

    /**
     * 检查节点是否包含指定池
     */
    public boolean hasPool(String poolId) {
        return poolCache.containsKey(poolId);
    }

    /**
     * 异步获取池信息 - 智能路由
     */
    public CompletableFuture<List<PoolInfo>> getPoolInfoAsync(String targetNodeId) {
        return waitForDeployment().thenCompose(v -> 
            smartRoute(targetNodeId,
                // 本地调用
                () -> {
                    CompletableFuture<List<PoolInfo>> future = new CompletableFuture<>();
                    try {
                        List<PoolInfo> poolInfoList = getPoolInfoDirect();
                        future.complete(poolInfoList);
                    } catch (Exception e) {
                        future.completeExceptionally(e);
                    }
                    return future;
                },
                // 远程调用
                () -> {
                    CompletableFuture<List<PoolInfo>> future = new CompletableFuture<>();
                    
                    String address = StorageNodeVerticle.ADDRESS_PREFIX + targetNodeId + StorageNodeVerticle.ADDRESS_GET_POOL_INFO;
                    
                    vertx.eventBus().request(address, new JsonObject(), reply -> {
                        if (reply.succeeded()) {
                            JsonObject response = (JsonObject) reply.result().body();
                            if (response.getBoolean("success", false)) {
                                List<PoolInfo> poolInfoList = new ArrayList<>();
                                List<JsonObject> poolsJson = response.getJsonArray("pools").getList();
                                
                                for (JsonObject poolJson : poolsJson) {
                                    PoolInfo info = new PoolInfo();
                                    info.setPoolId(poolJson.getString("poolId"));
                                    info.setPoolType(poolJson.getString("poolType"));
                                    info.setObjectCount(poolJson.getInteger("objectCount", 0));
                                    poolInfoList.add(info);
                                }
                                future.complete(poolInfoList);
                            } else {
                                future.completeExceptionally(new RuntimeException(response.getString("error")));
                            }
                        } else {
                            future.completeExceptionally(reply.cause());
                        }
                    });
                    
                    return future;
                }
            )
        );
    }

    /**
     * 直接获取池信息
     */
    private List<PoolInfo> getPoolInfoDirect() {
        List<PoolInfo> poolInfoList = new ArrayList<>();
        for (StoragePool pool : verticle.getPoolsDirect().values()) {
            PoolInfo info = new PoolInfo();
            info.setPoolId(pool.getPoolId());
            info.setPoolType(pool.getPoolType());
            info.setObjectCount(getPoolObjectCount(pool));
            poolInfoList.add(info);
        }
        return poolInfoList;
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
     * 同步获取池信息
     */
    public List<PoolInfo> getPoolInfo() {
        try {
            return getPoolInfoAsync(nodeId).get();
        } catch (Exception e) {
            throw new RuntimeException("获取池信息失败", e);
        }
    }

    /**
     * 异步健康检查 - 智能路由
     */
    public CompletableFuture<Boolean> isHealthyAsync(String targetNodeId) {
        return waitForDeployment().thenCompose(v -> 
            smartRoute(targetNodeId,
                // 本地调用
                () -> {
                    CompletableFuture<Boolean> future = new CompletableFuture<>();
                    try {
                        boolean healthy = isHealthyDirect();
                        future.complete(healthy);
                    } catch (Exception e) {
                        future.complete(false);
                    }
                    return future;
                },
                // 远程调用
                () -> {
                    CompletableFuture<Boolean> future = new CompletableFuture<>();
                    
                    String address = StorageNodeVerticle.ADDRESS_PREFIX + targetNodeId + StorageNodeVerticle.ADDRESS_HEALTH_CHECK;
                    
                    vertx.eventBus().request(address, new JsonObject(), reply -> {
                        if (reply.succeeded()) {
                            JsonObject response = (JsonObject) reply.result().body();
                            boolean healthy = response.getBoolean("healthy", false);
                            future.complete(healthy);
                        } else {
                            future.complete(false);
                        }
                    });
                    
                    return future;
                }
            )
        );
    }

    /**
     * 直接健康检查
     */
    private boolean isHealthyDirect() {
        return verticle.isHealthyDirect();
    }

    /**
     * 同步健康检查
     */
    public boolean isHealthy() {
        try {
            return isHealthyAsync(nodeId).get();
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * 异步写入对象 - 智能路由
     */
    public CompletableFuture<Boolean> writeObjectAsync(String targetNodeId, String poolId, String objectKey, byte[] data) {
        return waitForDeployment().thenCompose(v -> 
            smartRoute(targetNodeId,
                // 本地调用
                () -> {
                    CompletableFuture<Boolean> future = new CompletableFuture<>();
                    try {
                        boolean success = writeObjectDirect(poolId, objectKey, data);
                        future.complete(success);
                    } catch (Exception e) {
                        future.completeExceptionally(e);
                    }
                    return future;
                },
                // 远程调用
                () -> {
                    CompletableFuture<Boolean> future = new CompletableFuture<>();
                    
                    JsonObject request = new JsonObject()
                        .put("poolId", poolId)
                        .put("objectKey", objectKey)
                        .put("data", java.util.Base64.getEncoder().encodeToString(data));
                        
                    String address = StorageNodeVerticle.ADDRESS_PREFIX + targetNodeId + StorageNodeVerticle.ADDRESS_WRITE_OBJECT;
                    
                    vertx.eventBus().request(address, request, reply -> {
                        if (reply.succeeded()) {
                            JsonObject response = (JsonObject) reply.result().body();
                            boolean success = response.getBoolean("success", false);
                            future.complete(success);
                        } else {
                            future.completeExceptionally(reply.cause());
                        }
                    });
                    
                    return future;
                }
            )
        );
    }

    /**
     * 直接写入对象
     */
    private boolean writeObjectDirect(String poolId, String objectKey, byte[] data) {
        try {
            StoragePool pool = verticle.getPoolDirect(poolId);
            if (pool == null) {
                System.err.println("存储池不存在: " + poolId);
                return false;
            }
            
            boolean success = pool.writeObject(objectKey, data);
            if (success) {
                //System.out.println("直接写入对象成功: " + objectKey + " -> " + nodeId);
            }
            return success;
            
        } catch (Exception e) {
            System.err.println("直接写入对象失败: " + e.getMessage());
            return false;
        }
    }

    /**
     * 异步读取对象 - 智能路由
     */
    public CompletableFuture<byte[]> readObjectAsync(String targetNodeId, String poolId, String objectKey) {
        return waitForDeployment().thenCompose(v -> 
            smartRoute(targetNodeId,
                // 本地调用
                () -> {
                    CompletableFuture<byte[]> future = new CompletableFuture<>();
                    try {
                        byte[] data = readObjectDirect(poolId, objectKey);
                        future.complete(data);
                    } catch (Exception e) {
                        future.completeExceptionally(e);
                    }
                    return future;
                },
                // 远程调用
                () -> {
                    CompletableFuture<byte[]> future = new CompletableFuture<>();
                    
                    JsonObject request = new JsonObject()
                        .put("poolId", poolId)
                        .put("objectKey", objectKey);
                        
                    String address = StorageNodeVerticle.ADDRESS_PREFIX + targetNodeId + StorageNodeVerticle.ADDRESS_READ_OBJECT;
                    
                    vertx.eventBus().request(address, request, reply -> {
                        if (reply.succeeded()) {
                            JsonObject response = (JsonObject) reply.result().body();
                            if (response.getBoolean("success", false)) {
                                String dataBase64 = response.getString("data");
                                byte[] data = java.util.Base64.getDecoder().decode(dataBase64);
                                future.complete(data);
                            } else {
                                future.completeExceptionally(new RuntimeException(response.getString("error")));
                            }
                        } else {
                            future.completeExceptionally(reply.cause());
                        }
                    });
                    
                    return future;
                }
            )
        );
    }

    /**
     * 直接读取对象
     */
    private byte[] readObjectDirect(String poolId, String objectKey) throws Exception {
        StoragePool pool = verticle.getPoolDirect(poolId);
        if (pool == null) {
            throw new Exception("存储池不存在: " + poolId);
        }
        
        return pool.readObject(objectKey);
    }

    /**
     * 异步删除对象 - 智能路由
     */
    public CompletableFuture<Boolean> deleteObjectAsync(String targetNodeId, String poolId, String objectKey) {
        return waitForDeployment().thenCompose(v -> 
            smartRoute(targetNodeId,
                // 本地调用
                () -> {
                    CompletableFuture<Boolean> future = new CompletableFuture<>();
                    try {
                        boolean success = deleteObjectDirect(poolId, objectKey);
                        future.complete(success);
                    } catch (Exception e) {
                        future.completeExceptionally(e);
                    }
                    return future;
                },
                // 远程调用
                () -> {
                    CompletableFuture<Boolean> future = new CompletableFuture<>();
                    
                    JsonObject request = new JsonObject()
                        .put("poolId", poolId)
                        .put("objectKey", objectKey);
                        
                    String address = StorageNodeVerticle.ADDRESS_PREFIX + targetNodeId + StorageNodeVerticle.ADDRESS_DELETE_OBJECT;
                    
                    vertx.eventBus().request(address, request, reply -> {
                        if (reply.succeeded()) {
                            JsonObject response = (JsonObject) reply.result().body();
                            boolean success = response.getBoolean("success", false);
                            future.complete(success);
                        } else {
                            future.completeExceptionally(reply.cause());
                        }
                    });
                    
                    return future;
                }
            )
        );
    }

    /**
     * 直接删除对象
     */
    private boolean deleteObjectDirect(String poolId, String objectKey) {
        try {
            StoragePool pool = verticle.getPoolDirect(poolId);
            if (pool == null) {
                System.err.println("存储池不存在: " + poolId);
                return false;
            }
            
            boolean success = pool.deleteObject(objectKey);
            if (success) {
                System.out.println("直接删除对象成功: " + objectKey + " -> " + nodeId);
            }
            return success;
            
        } catch (Exception e) {
            System.err.println("直接删除对象失败: " + e.getMessage());
            return false;
        }
    }

    /**
     * 关闭适配器
     */
    public void close() {
        if (deploymentId != null) {
            vertx.undeploy(deploymentId, result -> {
                if (result.succeeded()) {
                    System.out.println("存储节点Verticle卸载成功: " + nodeId);
                } else {
                    System.err.println("存储节点Verticle卸载失败: " + nodeId + " - " + result.cause().getMessage());
                }
            });
        }
    }

    // Getters
    public String getNodeId() { return nodeId; }
    public String getHost() { return host; }
    public int getPort() { return port; }
    public StorageNodeVerticle.NodeStatus getStatus() { return verticle.getStatus(); }
    public Map<String, StoragePool> getPools() { return poolCache; }
    public boolean isDeployed() { return isDeployed; }
} 