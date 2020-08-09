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

    public ScheduledJob scheduleOnce(String name, long delayMs, Runnable task) {
        AtomicInteger counter = new AtomicInteger(0);
        ScheduledFuture<?> future = executor.schedule(wrap(name, task, counter), delayMs, TimeUnit.MILLISECONDS);
        ScheduledJob job = new ScheduledJob(name, future, counter);
        jobs.put(name, job);
        return job;
    }

    public ScheduledJob scheduleAtFixedRate(String name, long initialDelayMs, long periodMs, Runnable task) {
        if (periodMs <= 0) {
            throw new IllegalArgumentException("Period must be positive");
        }
        AtomicInteger counter = new AtomicInteger(0);
        ScheduledFuture<?> future = executor.scheduleAtFixedRate(
                wrap(name, task, counter),
                initialDelayMs,
                periodMs,
                TimeUnit.MILLISECONDS
        );
        ScheduledJob job = new ScheduledJob(name, future, counter);
        jobs.put(name, job);
        return job;
    }

    public boolean cancelJob(String name) {
        ScheduledJob job = jobs.get(name);
        return job != null && job.cancel();
    }

    public Map<String, ScheduledJob> getJobs() {
        return Collections.unmodifiableMap(jobs);
    }

    private Runnable wrap(String name, Runnable task, AtomicInteger counter) {
        return () -> {
            try {
                counter.incrementAndGet();
                task.run();
            } catch (Throwable t) {
                errorHandler.accept(name, t);
            }
        };
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
