package com.pszewczykpl.events;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Thread-safe in-memory pub/sub EventBus supporting exact topics, prefix wildcards (e.g. "order.*"),
 * dead-event callbacks, and synchronous or asynchronous delivery.
 */
public final class EventBus implements AutoCloseable {
    private final Map<String, CopyOnWriteArrayList<EventListener>> subscribers = new ConcurrentHashMap<>();
    private final CopyOnWriteArrayList<EventListener> deadEventListeners = new CopyOnWriteArrayList<>();
    private final ExecutorService executor;
    private final boolean ownsExecutor;

    public EventBus() {
        this(Executors.newFixedThreadPool(4), true);
    }

    public EventBus(ExecutorService executor) {
        this(executor, false);
    }

    private EventBus(ExecutorService executor, boolean ownsExecutor) {
        this.executor = executor;
        this.ownsExecutor = ownsExecutor;
    }
}
