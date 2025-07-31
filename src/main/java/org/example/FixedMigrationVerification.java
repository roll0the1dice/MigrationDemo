package org.example;


import java.util.*;

/**
 * 修复后的验证逻辑
 */
public class FixedMigrationVerification {

    /**
     * 验证迁移结果（使用Key映射）
     */
    public static void verifyMigrationResult(FixedDistributedStoragePool sourcePool,
                                             FixedDistributedStoragePool targetPool,
                                             List<ObjectMetadata> objects,
                                             ObjectKeyMappingManager keyMappingManager) {
        System.out.println("\n=== 迁移结果验证 ===");

        for (ObjectMetadata object : objects) {
            try {
                String sourceKey = object.getObjectKey();
                String targetKey = keyMappingManager.getTargetKey(sourceKey);

                if (targetKey == null) {
                    System.out.println("✗ 对象迁移失败: " + sourceKey + " (未找到目标Key映射)");
                    continue;
                }

                // 检查目标池是否包含对象（使用目标Key）
                if (targetPool.contains(targetKey)) {
                    System.out.println("✓ 对象迁移成功: " + sourceKey + " -> " + targetKey);

                    // 读取并验证数据
                    byte[] sourceData = sourcePool.readObject(sourceKey);
                    byte[] targetData = targetPool.readObject(targetKey);

                    if (Arrays.equals(sourceData, targetData)) {
                        System.out.println("  ✓ 数据一致性验证通过");
                    } else {
                        System.out.println("  ✗ 数据一致性验证失败");
                    }
                } else {
                    System.out.println("✗ 对象迁移失败: " + sourceKey + " -> " + targetKey + " (目标池中不存在)");
                }
            } catch (Exception e) {
                System.err.println("✗ 验证对象失败: " + object.getObjectKey() + ", 错误: " + e.getMessage());
            }
        }

        // 显示Key映射统计
        System.out.println("\nKey映射统计: " + keyMappingManager.getStatistics());

        // 显示池统计信息
        System.out.println("源池统计: " + sourcePool.getStatistics());
        System.out.println("目标池统计: " + targetPool.getStatistics());
    }

    /**
     * 验证迁移结果（使用元数据中的目标Key）
     */
    public static void verifyMigrationResultByMetadata(DistributedStoragePool sourcePool,
                                                       DistributedStoragePool targetPool,
                                                       List<ObjectMetadata> objects) {
        System.out.println("\n=== 基于元数据的迁移结果验证 ===");

        for (ObjectMetadata object : objects) {
            try {
                String sourceKey = object.getObjectKey();
                String targetKey = object.getTargetObjectKey();

                if (targetKey == null) {
                    System.out.println("✗ 对象迁移失败: " + sourceKey + " (元数据中未记录目标Key)");
                    continue;
                }

                // 检查目标池是否包含对象（使用元数据中的目标Key）
                if (targetPool.contains(targetKey)) {
                    System.out.println("✓ 对象迁移成功: " + sourceKey + " -> " + targetKey);

                    // 读取并验证数据
                    byte[] sourceData = sourcePool.readObject(sourceKey);
                    byte[] targetData = targetPool.readObject(targetKey);

                    if (Arrays.equals(sourceData, targetData)) {
                        System.out.println("  ✓ 数据一致性验证通过");
                    } else {
                        System.out.println("  ✗ 数据一致性验证失败");
                    }
                } else {
                    System.out.println("✗ 对象迁移失败: " + sourceKey + " -> " + targetKey + " (目标池中不存在)");
                }
            } catch (Exception e) {
                System.err.println("✗ 验证对象失败: " + object.getObjectKey() + ", 错误: " + e.getMessage());
            }
        }
    }
}
