# Java Event Bus & Task Scheduler

A zero-dependency, thread-safe in-memory pub/sub event bus and periodic task scheduler written in Java 11 LTS using `java.util.concurrent` primitives.

## Features

- **Thread-safe `EventBus`** — Exact topic matching, prefix wildcards (`order.*`), global listeners (`*`), clean `Subscription.cancel()`, dead-event callbacks, and both synchronous and `CompletableFuture`-based async dispatch
- **`TaskScheduler`** — One-shot delayed jobs and periodic fixed-rate jobs backed by `ScheduledExecutorService`, with execution counters, cancellation, and exception isolation so a failing tick does not terminate a recurring job

## Requirements

- JDK 11 (LTS)

## Compile and Run

```bash
mkdir -p out
javac --release 11 -d out $(find src tests -name "*.java")
```

Run the demo:

```bash
java -cp out com.pszewczykpl.Main
```

Run the test suite:

```bash
java -cp out com.pszewczykpl.EventBusSchedulerTest
```

Example test output:

```
[PASS] EventBus delivers exact, wildcard, and global subscriptions
[PASS] EventBus unsubscribe stops further delivery and dead events trigger fallback
[PASS] EventBus publishAsync executes listeners concurrently
[PASS] TaskScheduler executes one-shot delayed job
[PASS] TaskScheduler runs periodic job and supports cancellation and error isolation

Summary: 5 passed, 0 failed
```
