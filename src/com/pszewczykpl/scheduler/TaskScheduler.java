package com.pszewczykpl.scheduler;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

/**
 * Lightweight periodic and delayed task scheduler backed by ScheduledExecutorService.
 */
public final class TaskScheduler implements AutoCloseable {
    private final ScheduledExecutorService executor;
    private final Map<String, ScheduledJob> jobs = new ConcurrentHashMap<>();
    private final BiConsumer<String, Throwable> errorHandler;

    public TaskScheduler(int poolSize) {
        this(poolSize, (name, err) -> System.err.println("Job '" + name + "' failed: " + err.getMessage()));
    }

    public TaskScheduler(int poolSize, BiConsumer<String, Throwable> errorHandler) {
        if (poolSize <= 0) {
            throw new IllegalArgumentException("Pool size must be positive");
        }
        this.executor = Executors.newScheduledThreadPool(poolSize);
        this.errorHandler = errorHandler;
    }
}
