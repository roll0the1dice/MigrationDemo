package org.example;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;


/**
 * 内存存储池实现（用于演示）
 */
class MemoryStoragePool implements StoragePool {
    private final String poolId;
    private final Map<String, byte[]> storage = new ConcurrentHashMap<>();
    private final Map<String, byte[]> storageBackup = new ConcurrentHashMap<>();

    public MemoryStoragePool(String poolId) {
        this.poolId = poolId;
    }

    @Override
    public String getPoolId() {
        return poolId;
    }

    @Override
    public byte[] readObject(String objectKey) throws Exception {
        byte[] data = storageBackup.get(objectKey);
        if (data == null) {
            throw new Exception("对象不存在: " + objectKey);
        }
        return data;
    }

    @Override
    public boolean writeObject(String objectKey, byte[] data) {
        try {
            storage.put(objectKey, data);
            storageBackup.put(objectKey, data);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    @Override
    public boolean contains(String objectKey) {
        return storage.containsKey(objectKey);
    }

    @Override
    public String getPoolType() {
        return "MemoryStoragePool";
    }

    @Override
    public boolean deleteObject(String objectKey) throws Exception {
        if (!storage.containsKey(objectKey)) {
            throw new Exception("对象不存在，无法删除: " + objectKey);
        }

        byte[] removedData = storage.remove(objectKey);
        if (removedData != null) {
            System.out.println("成功删除对象: " + objectKey + " (大小: " + removedData.length + " 字节)");
            return true;
        } else {
            System.err.println("删除对象失败: " + objectKey);
            return false;
        }
    }

    public int getObjectCount() {
        return storage.size();
    }
}
