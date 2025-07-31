package org.example;

public interface StoragePool {
    String getPoolId();
    byte[] readObject(String objectKey) throws Exception;
    boolean writeObject(String objectKey, byte[] data);
    boolean contains(String objectKey);
    String getPoolType();
    // 新增：删除对象方法
    boolean deleteObject(String objectKey) throws Exception;
}
