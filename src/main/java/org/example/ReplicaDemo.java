package org.example;

import io.reactivex.processors.UnicastProcessor;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * 副本复制策略 Demo
 * 演示 packageSize 在副本复制中的作用
 */
public class ReplicaDemo {

    public static void main(String[] args) {
        ReplicaDemo demo = new ReplicaDemo();
        demo.runDemo();
    }

    public void runDemo() {
        System.out.println("=== 副本复制策略 Demo ===\n");

        // 1. 配置参数
        int k = 3;  // 副本数量
        int m = 0;  // 校验块数量（副本模式为0）
        int packageSize = 128 * 1024;  // 128KB 分块大小

        System.out.println("配置参数:");
        System.out.println("- 副本数量 (k): " + k);
        System.out.println("- 校验块数量 (m): " + m);
        System.out.println("- 分块大小 (packageSize): " + packageSize + " bytes (" + (packageSize / 1024) + "KB)");
        System.out.println();

        // 2. 创建模拟数据
        byte[] originalData = generateTestData(500 * 1024);  // 500KB 测试数据
        System.out.println("原始数据大小: " + originalData.length + " bytes (" + (originalData.length / 1024) + "KB)");
        System.out.println("预计分块数量: " + (int) Math.ceil((double) originalData.length / packageSize));
        System.out.println();

        // 3. 创建副本编码器
        ReplicaEncoder encoder = new ReplicaEncoder(k, m, packageSize);

        // 4. 创建模拟的副本节点
        List<MockReplicaNode> replicaNodes = createReplicaNodes(k);

        // 5. 执行副本复制过程
        System.out.println("开始副本复制过程...");
        long startTime = System.currentTimeMillis();

        try {
            // 写入数据到编码器
            encoder.put(originalData);
            encoder.complete();

            // 获取编码后的数据流
            UnicastProcessor<byte[]>[] dataFluxes = encoder.data();

            // 将数据分发到各个副本节点
            CountDownLatch latch = new CountDownLatch(k);
            for (int i = 0; i < k; i++) {
                final int nodeIndex = i;
                dataFluxes[i].subscribe(
                        data -> {
                            // 接收数据块
                            replicaNodes.get(nodeIndex).receiveData(data);
                        },
                        error -> {
                            System.err.println("副本节点 " + nodeIndex + " 接收数据失败: " + error.getMessage());
                            latch.countDown();
                        },
                        () -> {
                            System.out.println("副本节点 " + nodeIndex + " 接收完成");
                            latch.countDown();
                        }
                );
            }

            // 等待所有副本节点完成
            latch.await(30, TimeUnit.SECONDS);

        } catch (Exception e) {
            System.err.println("副本复制过程失败: " + e.getMessage());
            e.printStackTrace();
        }

        long endTime = System.currentTimeMillis();
        System.out.println("副本复制完成，耗时: " + (endTime - startTime) + "ms");
        System.out.println();

        // 6. 验证副本数据
        System.out.println("验证副本数据...");
        verifyReplicas(replicaNodes, originalData);

        // 7. 演示故障恢复
        System.out.println("\n演示故障恢复...");
        demonstrateFaultTolerance(replicaNodes, originalData);
    }

    /**
     * 副本编码器 - 模拟 ReplicaEncoder
     */
    static class ReplicaEncoder {
        private UnicastProcessor<byte[]>[] dataFluxes;
        private byte[] srcBytes;
        private int index = 0;
        private int packageSize;
        private long size = 0L;

        @SuppressWarnings("unchecked")
        public ReplicaEncoder(int k, int m, int packageSize) {
            this.packageSize = packageSize;
            this.dataFluxes = new UnicastProcessor[k + m];

            for (int i = 0; i < k + m; i++) {
                dataFluxes[i] = UnicastProcessor.create();
            }

            srcBytes = new byte[packageSize];
            System.out.println("创建副本编码器，分块大小: " + packageSize + " bytes");
        }

        public void put(byte[] bytes) {
            size += bytes.length;
            int i = 0;

            while (i < bytes.length) {
                int copyLen = Math.min(bytes.length - i, srcBytes.length - index);
                System.arraycopy(bytes, i, srcBytes, index, copyLen);
                index += copyLen;
                i += copyLen;

                // 分块满了，立即写入所有副本
                if (index == srcBytes.length) {
                    flush();
                }
            }
        }

        protected void flush() {
            System.out.println("Flush 分块数据，大小: " + index + " bytes");

            // 将完整分块同时写入所有副本
            for (int i = 0; i < dataFluxes.length; i++) {
                byte[] packageData = new byte[index];
                System.arraycopy(srcBytes, 0, packageData, 0, index);
                dataFluxes[i].onNext(packageData);
                System.out.println("  发送到副本 " + i + ": " + packageData.length + " bytes");
            }

            index = 0;
            srcBytes = new byte[packageSize];
        }

        public void complete() {
            if (index != 0) {
                lastFlush();
            }

            for (UnicastProcessor<byte[]> data : dataFluxes) {
                data.onComplete();
            }

            System.out.println("编码完成，总数据大小: " + size + " bytes");
        }

        private void lastFlush() {
            System.out.println("Flush 最后分块数据，大小: " + index + " bytes");

            byte[] bytes = new byte[index];
            System.arraycopy(srcBytes, 0, bytes, 0, index);

            for (int i = 0; i < dataFluxes.length; i++) {
                dataFluxes[i].onNext(bytes);
                System.out.println("  发送到副本 " + i + ": " + bytes.length + " bytes");
            }

            index = 0;
        }

        public UnicastProcessor<byte[]>[] data() {
            return dataFluxes;
        }
    }

    /**
     * 模拟副本节点
     */
    static class MockReplicaNode {
        private final int nodeId;
        private final ByteArrayOutputStream dataBuffer;
        private final List<byte[]> receivedPackages;
        private boolean isHealthy = true;

        public MockReplicaNode(int nodeId) {
            this.nodeId = nodeId;
            this.dataBuffer = new ByteArrayOutputStream();
            this.receivedPackages = new ArrayList<>();
        }

        public void receiveData(byte[] data) {
            if (!isHealthy) {
                System.out.println("副本节点 " + nodeId + " 故障，无法接收数据");
                return;
            }

            try {
                dataBuffer.write(data);
                receivedPackages.add(data);
                System.out.println("副本节点 " + nodeId + " 接收数据包，大小: " + data.length + " bytes");
            } catch (IOException e) {
                System.err.println("副本节点 " + nodeId + " 写入数据失败: " + e.getMessage());
            }
        }

        public byte[] getData() {
            return dataBuffer.toByteArray();
        }

        public List<byte[]> getReceivedPackages() {
            return receivedPackages;
        }

        public boolean isHealthy() {
            return isHealthy;
        }

        public void setHealthy(boolean healthy) {
            this.isHealthy = healthy;
        }

        public int getNodeId() {
            return nodeId;
        }
    }

    /**
     * 创建模拟的副本节点
     */
    private List<MockReplicaNode> createReplicaNodes(int k) {
        List<MockReplicaNode> nodes = new ArrayList<>();
        for (int i = 0; i < k; i++) {
            nodes.add(new MockReplicaNode(i));
        }
        System.out.println("创建 " + k + " 个副本节点");
        return nodes;
    }

    /**
     * 生成测试数据
     */
    private byte[] generateTestData(int size) {
        byte[] data = new byte[size];
        for (int i = 0; i < size; i++) {
            data[i] = (byte) (i % 256);
        }
        return data;
    }

    /**
     * 验证副本数据
     */
    private void verifyReplicas(List<MockReplicaNode> replicaNodes, byte[] originalData) {
        System.out.println("验证副本数据一致性...");

        boolean allConsistent = true;
        for (int i = 0; i < replicaNodes.size(); i++) {
            MockReplicaNode node = replicaNodes.get(i);
            byte[] replicaData = node.getData();

            if (replicaData.length != originalData.length) {
                System.err.println("副本 " + i + " 数据长度不匹配: 期望 " + originalData.length + ", 实际 " + replicaData.length);
                allConsistent = false;
                continue;
            }

            boolean dataMatch = true;
            for (int j = 0; j < originalData.length; j++) {
                if (replicaData[j] != originalData[j]) {
                    System.err.println("副本 " + i + " 数据不匹配，位置: " + j);
                    dataMatch = false;
                    break;
                }
            }

            if (dataMatch) {
                System.out.println("副本 " + i + " 数据验证通过，大小: " + replicaData.length + " bytes");
                System.out.println("  接收分块数量: " + node.getReceivedPackages().size());
            } else {
                System.err.println("副本 " + i + " 数据验证失败");
                allConsistent = false;
            }
        }

        if (allConsistent) {
            System.out.println("✓ 所有副本数据一致");
        } else {
            System.err.println("✗ 副本数据不一致");
        }
    }

    /**
     * 演示故障恢复
     */
    private void demonstrateFaultTolerance(List<MockReplicaNode> replicaNodes, byte[] originalData) {
        System.out.println("模拟副本节点故障...");

        // 模拟某个副本节点故障
        int failedNodeIndex = 1;
        replicaNodes.get(failedNodeIndex).setHealthy(false);
        System.out.println("副本节点 " + failedNodeIndex + " 发生故障");

        // 从其他健康副本恢复数据
        System.out.println("从健康副本恢复数据...");
        for (int i = 0; i < replicaNodes.size(); i++) {
            if (i != failedNodeIndex && replicaNodes.get(i).isHealthy()) {
                byte[] healthyData = replicaNodes.get(i).getData();
                System.out.println("从副本 " + i + " 恢复数据，大小: " + healthyData.length + " bytes");

                // 验证恢复的数据
                boolean recoverySuccess = true;
                for (int j = 0; j < originalData.length; j++) {
                    if (healthyData[j] != originalData[j]) {
                        System.err.println("恢复数据验证失败，位置: " + j);
                        recoverySuccess = false;
                        break;
                    }
                }

                if (recoverySuccess) {
                    System.out.println("✓ 从副本 " + i + " 恢复数据成功");
                    break;
                }
            }
        }

        // 恢复故障节点
        System.out.println("恢复故障节点...");
        replicaNodes.get(failedNodeIndex).setHealthy(true);

        // 重新同步数据到恢复的节点
        System.out.println("重新同步数据到恢复的节点...");
        ReplicaEncoder recoveryEncoder = new ReplicaEncoder(1, 0, 128 * 1024);
        recoveryEncoder.put(originalData);
        recoveryEncoder.complete();

        UnicastProcessor<byte[]> recoveryFlux = recoveryEncoder.data()[0];
        recoveryFlux.subscribe(
                data -> replicaNodes.get(failedNodeIndex).receiveData(data),
                error -> System.err.println("恢复同步失败: " + error.getMessage()),
                () -> System.out.println("✓ 故障节点数据恢复完成")
        );
    }
}

