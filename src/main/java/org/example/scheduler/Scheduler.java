package org.example.scheduler;

public interface Scheduler {
    void execute(Runnable task);
    void shutdown();
}