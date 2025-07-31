package org.example;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 扩展的对象元数据
 */
@Data
public class ObjectMetadata {
    private String objectKey;
    private long size;
    private String storageLocation;
    private long migrationTimestamp;
    private boolean deleted;
    private String targetPoolId;      // 新增：目标池ID
    private String targetObjectKey;   // 新增：目标对象Key

    public ObjectMetadata(String objectKey, long size) {
        this.objectKey = objectKey;
        this.size = size;
    }
}