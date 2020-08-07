package com.pszewczykpl.scheduler;

import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Metadata and cancellation handle for a scheduled task.
 */
public final class ScheduledJob {
    private final String name;
    private final ScheduledFuture<?> future;
    private final AtomicInteger executionCount;

    public ScheduledJob(String name, ScheduledFuture<?> future, AtomicInteger executionCount) {
        this.name = name;
        this.future = future;
        this.executionCount = executionCount;
    }

    public String getName() {
        return name;
    }

    public int getExecutionCount() {
        return executionCount.get();
    }

    public boolean cancel() {
        return future.cancel(false);
    }

    public boolean isCancelled() {
        return future.isCancelled();
    }

    public boolean isDone() {
        return future.isDone();
    }
}
