package org.example;


import java.util.concurrent.atomic.AtomicInteger;

/**
 * 节点健康状态
 */
public class NodeHealth {
    private long lastHeartbeat;
    private int errorCount;
    private final AtomicInteger activeConnections;

    public NodeHealth() {
        this.lastHeartbeat = System.currentTimeMillis();
        this.errorCount = 0;
        this.activeConnections = new AtomicInteger(0);
    }

    public boolean isHealthy() {
        return System.currentTimeMillis() - lastHeartbeat < 30000 && errorCount < 5;
    }

    public void updateHeartbeat() {
        this.lastHeartbeat = System.currentTimeMillis();
    }

    public void incrementErrorCount() {
        this.errorCount++;
    }

    public void resetErrorCount() {
        this.errorCount = 0;
    }
}
