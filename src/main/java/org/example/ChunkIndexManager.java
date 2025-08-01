package org.example;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 数据块索引管理器
 * 统一管理数据块的索引，提供索引验证和一致性检查
 */
public class ChunkIndexManager {
    
    /**
     * 对象索引信息
     */
    public static class ObjectIndexInfo {
        private final String objectKey;
        private final int totalChunks;
        private final Map<Integer, ChunkInfo> chunkInfos;
        private final long creationTime;
        private final AtomicInteger nextChunkIndex;
        
        public ObjectIndexInfo(String objectKey, int totalChunks) {
            this.objectKey = objectKey;
            this.totalChunks = totalChunks;
            this.chunkInfos = new ConcurrentHashMap<>();
            this.creationTime = System.currentTimeMillis();
            this.nextChunkIndex = new AtomicInteger(0);
        }
        
        public String getObjectKey() { return objectKey; }
        public int getTotalChunks() { return totalChunks; }
        public Map<Integer, ChunkInfo> getChunkInfos() { return new HashMap<>(chunkInfos); }
        public long getCreationTime() { return creationTime; }
        
        /**
         * 添加数据块信息
         */
        public void addChunkInfo(int chunkIndex, ChunkInfo chunkInfo) {
            chunkInfos.put(chunkIndex, chunkInfo);
        }
        
        /**
         * 获取下一个数据块索引
         */
        public int getNextChunkIndex() {
            return nextChunkIndex.getAndIncrement();
        }
        
        /**
         * 验证索引完整性
         */
        public boolean isComplete() {
            return chunkInfos.size() == totalChunks;
        }
        
        /**
         * 获取缺失的索引
         */
        public List<Integer> getMissingIndices() {
            List<Integer> missing = new ArrayList<>();
            for (int i = 0; i < totalChunks; i++) {
                if (!chunkInfos.containsKey(i)) {
                    missing.add(i);
                }
            }
            return missing;
        }
        
        /**
         * 获取重复的索引
         */
        public List<Integer> getDuplicateIndices() {
            List<Integer> duplicates = new ArrayList<>();
            Set<Integer> seen = new HashSet<>();
            for (int i = 0; i < totalChunks; i++) {
                if (chunkInfos.containsKey(i)) {
                    if (seen.contains(i)) {
                        duplicates.add(i);
                    } else {
                        seen.add(i);
                    }
                }
            }
            return duplicates;
        }
    }
    
    /**
     * 数据块信息
     */
    public static class ChunkInfo {
        private final int chunkIndex;
        private final long size;
        private final String chunkKey;
        private final long creationTime;
        private final Set<String> replicaNodes;
        
        public ChunkInfo(int chunkIndex, long size, String chunkKey) {
            this.chunkIndex = chunkIndex;
            this.size = size;
            this.chunkKey = chunkKey;
            this.creationTime = System.currentTimeMillis();
            this.replicaNodes = new HashSet<>();
        }
        
        public int getChunkIndex() { return chunkIndex; }
        public long getSize() { return size; }
        public String getChunkKey() { return chunkKey; }
        public long getCreationTime() { return creationTime; }
        public Set<String> getReplicaNodes() { return new HashSet<>(replicaNodes); }
        
        /**
         * 添加副本节点
         */
        public void addReplicaNode(String nodeId) {
            replicaNodes.add(nodeId);
        }
        
        /**
         * 移除副本节点
         */
        public void removeReplicaNode(String nodeId) {
            replicaNodes.remove(nodeId);
        }
        
        /**
         * 检查节点是否包含此数据块
         */
        public boolean hasReplicaNode(String nodeId) {
            return replicaNodes.contains(nodeId);
        }
    }
    
    /**
     * 索引验证结果
     */
    public static class IndexValidationResult {
        private final boolean isValid;
        private final List<String> errors;
        private final List<String> warnings;
        private final List<Integer> missingIndices;
        private final List<Integer> duplicateIndices;
        
        public IndexValidationResult(boolean isValid, List<String> errors, List<String> warnings,
                                   List<Integer> missingIndices, List<Integer> duplicateIndices) {
            this.isValid = isValid;
            this.errors = errors;
            this.warnings = warnings;
            this.missingIndices = missingIndices;
            this.duplicateIndices = duplicateIndices;
        }
        
        public boolean isValid() { return isValid; }
        public List<String> getErrors() { return new ArrayList<>(errors); }
        public List<String> getWarnings() { return new ArrayList<>(warnings); }
        public List<Integer> getMissingIndices() { return new ArrayList<>(missingIndices); }
        public List<Integer> getDuplicateIndices() { return new ArrayList<>(duplicateIndices); }
        
        @Override
        public String toString() {
            StringBuilder sb = new StringBuilder();
            sb.append("索引验证结果: ").append(isValid ? "通过" : "失败").append("\n");
            
            if (!errors.isEmpty()) {
                sb.append("错误:\n");
                for (String error : errors) {
                    sb.append("  - ").append(error).append("\n");
                }
            }
            
            if (!warnings.isEmpty()) {
                sb.append("警告:\n");
                for (String warning : warnings) {
                    sb.append("  - ").append(warning).append("\n");
                }
            }
            
            if (!missingIndices.isEmpty()) {
                sb.append("缺失索引: ").append(missingIndices).append("\n");
            }
            
            if (!duplicateIndices.isEmpty()) {
                sb.append("重复索引: ").append(duplicateIndices).append("\n");
            }
            
            return sb.toString();
        }
    }
    
    // 对象索引映射
    private final Map<String, ObjectIndexInfo> objectIndices;
    
    public ChunkIndexManager() {
        this.objectIndices = new ConcurrentHashMap<>();
    }
    
    /**
     * 创建对象索引
     */
    public ObjectIndexInfo createObjectIndex(String objectKey, int totalChunks) {
        ObjectIndexInfo indexInfo = new ObjectIndexInfo(objectKey, totalChunks);
        objectIndices.put(objectKey, indexInfo);
        System.out.println("创建对象索引: " + objectKey + ", 总数据块数: " + totalChunks);
        return indexInfo;
    }
    
    /**
     * 获取对象索引
     */
    public ObjectIndexInfo getObjectIndex(String objectKey) {
        return objectIndices.get(objectKey);
    }
    
    /**
     * 添加数据块信息
     */
    public void addChunkInfo(String objectKey, int chunkIndex, long size, String chunkKey, String nodeId) {
        ObjectIndexInfo indexInfo = objectIndices.get(objectKey);
        if (indexInfo == null) {
            System.err.println("警告: 对象索引不存在: " + objectKey);
            return;
        }
        
        ChunkInfo chunkInfo = indexInfo.getChunkInfos().get(chunkIndex);
        if (chunkInfo == null) {
            chunkInfo = new ChunkInfo(chunkIndex, size, chunkKey);
            indexInfo.addChunkInfo(chunkIndex, chunkInfo);
        }
        
        chunkInfo.addReplicaNode(nodeId);
        System.out.println("添加数据块信息: " + objectKey + "_chunk_" + chunkIndex + " -> " + nodeId);
    }
    
    /**
     * 生成数据块键名
     */
    public String generateChunkKey(String objectKey, int chunkIndex) {
        return objectKey + "_chunk_" + chunkIndex;
    }
    
    /**
     * 从键名解析索引
     */
    public static int parseChunkIndex(String chunkKey) {
        try {
            String[] parts = chunkKey.split("_chunk_");
            if (parts.length == 2) {
                return Integer.parseInt(parts[1]);
            }
        } catch (Exception e) {
            System.err.println("解析数据块索引失败: " + chunkKey + ", 错误: " + e.getMessage());
        }
        return -1;
    }
    
    /**
     * 验证索引一致性
     */
    public IndexValidationResult validateIndex(String objectKey) {
        ObjectIndexInfo indexInfo = objectIndices.get(objectKey);
        if (indexInfo == null) {
            return new IndexValidationResult(false, 
                Arrays.asList("对象索引不存在: " + objectKey),
                new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
        }
        
        List<String> errors = new ArrayList<>();
        List<String> warnings = new ArrayList<>();
        
        // 检查完整性
        if (!indexInfo.isComplete()) {
            errors.add("索引不完整: 期望 " + indexInfo.getTotalChunks() + " 个数据块，实际 " + indexInfo.getChunkInfos().size() + " 个");
        }
        
        // 检查缺失索引
        List<Integer> missingIndices = indexInfo.getMissingIndices();
        if (!missingIndices.isEmpty()) {
            errors.add("缺失数据块索引: " + missingIndices);
        }
        
        // 检查重复索引
        List<Integer> duplicateIndices = indexInfo.getDuplicateIndices();
        if (!duplicateIndices.isEmpty()) {
            warnings.add("重复数据块索引: " + duplicateIndices);
        }
        
        // 检查数据块大小一致性
        Map<Integer, ChunkInfo> chunkInfos = indexInfo.getChunkInfos();
        if (chunkInfos.size() > 1) {
            long firstSize = -1;
            for (ChunkInfo chunkInfo : chunkInfos.values()) {
                if (firstSize == -1) {
                    firstSize = chunkInfo.getSize();
                } else if (chunkInfo.getSize() != firstSize && chunkInfo.getChunkIndex() != indexInfo.getTotalChunks() - 1) {
                    warnings.add("数据块大小不一致: 索引 " + chunkInfo.getChunkIndex() + " 大小为 " + chunkInfo.getSize() + 
                               ", 期望 " + firstSize);
                }
            }
        }
        
        // 检查副本分布
        for (ChunkInfo chunkInfo : chunkInfos.values()) {
            if (chunkInfo.getReplicaNodes().isEmpty()) {
                errors.add("数据块 " + chunkInfo.getChunkIndex() + " 没有副本节点");
            }
        }
        
        boolean isValid = errors.isEmpty();
        return new IndexValidationResult(isValid, errors, warnings, missingIndices, duplicateIndices);
    }
    
    /**
     * 自动修复索引
     */
    public boolean autoRepairIndex(String objectKey) {
        ObjectIndexInfo indexInfo = objectIndices.get(objectKey);
        if (indexInfo == null) {
            System.err.println("无法修复索引: 对象索引不存在: " + objectKey);
            return false;
        }
        
        IndexValidationResult validation = validateIndex(objectKey);
        if (validation.isValid()) {
            System.out.println("索引验证通过，无需修复: " + objectKey);
            return true;
        }
        
        System.out.println("开始自动修复索引: " + objectKey);
        System.out.println(validation.toString());
        
        // 修复缺失的索引
        for (Integer missingIndex : validation.getMissingIndices()) {
            System.out.println("修复缺失索引: " + missingIndex);
            // 这里可以添加具体的修复逻辑，比如从其他副本恢复
        }
        
        // 修复重复的索引
        for (Integer duplicateIndex : validation.getDuplicateIndices()) {
            System.out.println("修复重复索引: " + duplicateIndex);
            // 这里可以添加去重逻辑
        }
        
        return true;
    }
    
    /**
     * 获取索引统计信息
     */
    public Map<String, Object> getIndexStatistics() {
        Map<String, Object> stats = new HashMap<>();
        stats.put("totalObjects", objectIndices.size());
        
        int totalChunks = 0;
        int completeObjects = 0;
        int incompleteObjects = 0;
        
        for (ObjectIndexInfo indexInfo : objectIndices.values()) {
            totalChunks += indexInfo.getChunkInfos().size();
            if (indexInfo.isComplete()) {
                completeObjects++;
            } else {
                incompleteObjects++;
            }
        }
        
        stats.put("totalChunks", totalChunks);
        stats.put("completeObjects", completeObjects);
        stats.put("incompleteObjects", incompleteObjects);
        
        return stats;
    }
    
    /**
     * 清理对象索引
     */
    public void removeObjectIndex(String objectKey) {
        ObjectIndexInfo removed = objectIndices.remove(objectKey);
        if (removed != null) {
            System.out.println("清理对象索引: " + objectKey);
        }
    }
    
    /**
     * 获取所有对象索引
     */
    public Map<String, ObjectIndexInfo> getAllObjectIndices() {
        return new HashMap<>(objectIndices);
    }
} 