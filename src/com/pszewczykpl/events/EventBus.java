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

    public Subscription subscribe(String topicPattern, EventListener listener) {
        if (topicPattern == null || topicPattern.trim().isEmpty()) {
            throw new IllegalArgumentException("Topic pattern must not be empty");
        }
        if (listener == null) {
            throw new IllegalArgumentException("Listener must not be null");
        }

        final String pattern = topicPattern.trim();
        CopyOnWriteArrayList<EventListener> list =
                subscribers.computeIfAbsent(pattern, k -> new CopyOnWriteArrayList<>());
        list.add(listener);

        final AtomicBoolean active = new AtomicBoolean(true);
        return new Subscription() {
            @Override
            public void cancel() {
                if (active.compareAndSet(true, false)) {
                    list.remove(listener);
                }
            }

            @Override
            public boolean isActive() {
                return active.get();
            }
        };
    }

    public void onDeadEvent(EventListener listener) {
        if (listener != null) {
            deadEventListeners.add(listener);
        }
    }

    public int publish(Event event) {
        List<EventListener> targets = matchListeners(event.getTopic());
        if (targets.isEmpty()) {
            for (EventListener deadListener : deadEventListeners) {
                deadListener.onEvent(event);
            }
            return 0;
        }
        for (EventListener listener : targets) {
            listener.onEvent(event);
        }
        return targets.size();
    }

    public CompletableFuture<Integer> publishAsync(Event event) {
        List<EventListener> targets = matchListeners(event.getTopic());
        if (targets.isEmpty()) {
            return CompletableFuture.supplyAsync(() -> {
                for (EventListener deadListener : deadEventListeners) {
                    deadListener.onEvent(event);
                }
                return 0;
            }, executor);
        }

        List<CompletableFuture<Void>> futures = new ArrayList<>(targets.size());
        for (EventListener listener : targets) {
            futures.add(CompletableFuture.runAsync(() -> listener.onEvent(event), executor));
        }

        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .thenApply(v -> targets.size());
    }

    private List<EventListener> matchListeners(String topic) {
        List<EventListener> matched = new ArrayList<>();
        for (Map.Entry<String, CopyOnWriteArrayList<EventListener>> entry : subscribers.entrySet()) {
            if (matchesPattern(entry.getKey(), topic)) {
                matched.addAll(entry.getValue());
            }
        }
        return matched;
    }

    static boolean matchesPattern(String pattern, String topic) {
        if ("*".equals(pattern) || pattern.equals(topic)) {
            return true;
        }
        if (pattern.endsWith(".*")) {
            String prefix = pattern.substring(0, pattern.length() - 1);
            return topic.startsWith(prefix);
        }
        return false;
    }

    @Override
    public void close() {
        if (ownsExecutor) {
            executor.shutdown();
        }
    }
}
