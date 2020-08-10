# Java Event Bus & Task Scheduler

A zero-dependency, thread-safe in-memory pub/sub event bus and periodic task scheduler written in Java 11 LTS using `java.util.concurrent` primitives.

## Features

- **Thread-safe `EventBus`** — Exact topic matching, prefix wildcards (`order.*`), global listeners (`*`), clean `Subscription.cancel()`, dead-event callbacks, and both synchronous and `CompletableFuture`-based async dispatch
- **`TaskScheduler`** — One-shot delayed jobs and periodic fixed-rate jobs backed by `ScheduledExecutorService`, with execution counters, cancellation, and exception isolation so a failing tick does not terminate a recurring job
