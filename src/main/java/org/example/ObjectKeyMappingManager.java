package org.example;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 对象Key映射管理器
 */
public class ObjectKeyMappingManager {
    private final Map<String, String> sourceToTargetMapping; // 源key -> 目标key
    private final Map<String, String> targetToSourceMapping; // 目标key -> 源key
    private final String requestId;

    public ObjectKeyMappingManager(String requestId) {
        this.requestId = requestId;
        this.sourceToTargetMapping = new ConcurrentHashMap<>();
        this.targetToSourceMapping = new ConcurrentHashMap<>();
    }

    /**
     * 记录key映射关系
     */
    public void recordMapping(String sourceKey, String targetKey) {
        sourceToTargetMapping.put(sourceKey, targetKey);
        targetToSourceMapping.put(targetKey, sourceKey);
        System.out.println("记录Key映射: " + sourceKey + " -> " + targetKey);
    }

    /**
     * 根据源key获取目标key
     */
    public String getTargetKey(String sourceKey) {
        return sourceToTargetMapping.get(sourceKey);
    }

    /**
     * 根据目标key获取源key
     */
    public String getSourceKey(String targetKey) {
        return targetToSourceMapping.get(targetKey);
    }

    /**
     * 检查是否存在映射关系
     */
    public boolean hasMapping(String sourceKey) {
        return sourceToTargetMapping.containsKey(sourceKey);
    }

    /**
     * 获取所有映射关系
     */
    public Map<String, String> getAllMappings() {
        return new HashMap<>(sourceToTargetMapping);
    }

    /**
     * 获取映射统计信息
     */
    public MappingStatistics getStatistics() {
        MappingStatistics stats = new MappingStatistics();
        stats.setRequestId(requestId);
        stats.setTotalMappings(sourceToTargetMapping.size());
        stats.setMappings(new HashMap<>(sourceToTargetMapping));
        return stats;
    }
}


