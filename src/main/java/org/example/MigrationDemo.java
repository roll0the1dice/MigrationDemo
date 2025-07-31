package org.example;

import java.util.Arrays;
import java.util.List;

/**
 * 迁移DEMO使用示例
 */
public class MigrationDemo {

    public static void main(String[] args) {
        // 1. 创建存储池
        StoragePool sourcePool = new MemoryStoragePool("source_pool");
        StoragePool targetPool = new MemoryStoragePool("target_pool");

        // 2. 在源池中写入一些测试数据
        setupTestData(sourcePool);

        // 3. 创建迁移管理器
        MigrationManager manager = new MigrationManager(sourcePool, targetPool, 3);

        // 4. 准备要迁移的对象列表
        List<ObjectMetadata> objects = Arrays.asList(
                new ObjectMetadata("object1.txt", 1024),
                new ObjectMetadata("object2.txt", 2048),
                new ObjectMetadata("object3.txt", 3072)
        );

        // 5. 执行迁移
        manager.migrateObjects(objects)
                .subscribe(
                        result -> {
                            System.out.println("迁移完成: " + result);
                            System.out.println("源池对象数: " + ((MemoryStoragePool) sourcePool).getObjectCount());
                            System.out.println("目标池对象数: " + ((MemoryStoragePool) targetPool).getObjectCount());
                        },
                        error -> System.err.println("迁移失败: " + error.getMessage())
                );

        // 等待迁移完成
        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 设置测试数据
     */
    private static void setupTestData(StoragePool pool) {
        try {
            pool.writeObject("object1.txt", "这是对象1的内容".getBytes());
            pool.writeObject("object2.txt", "这是对象2的内容，内容更长一些".getBytes());
            pool.writeObject("object3.txt", "这是对象3的内容，内容更加丰富".getBytes());
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
