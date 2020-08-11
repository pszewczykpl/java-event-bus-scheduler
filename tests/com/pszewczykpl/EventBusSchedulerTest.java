package com.pszewczykpl;

import com.pszewczykpl.events.Event;
import com.pszewczykpl.events.EventBus;
import com.pszewczykpl.events.Subscription;
import com.pszewczykpl.scheduler.ScheduledJob;
import com.pszewczykpl.scheduler.TaskScheduler;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public final class EventBusSchedulerTest {
    private static int passed = 0;
    private static int failed = 0;

    private static void assertEquals(Object expected, Object actual, String label) {
        if (!Objects.equals(expected, actual)) {
            throw new AssertionError(label + " - expected: " + expected + ", actual: " + actual);
        }
    }

    private static void assertTrue(boolean cond, String label) {
        if (!cond) {
            throw new AssertionError(label + " - expected true");
        }
    }

    private static void run(String name, ThrowingRunnable fn) {
        try {
            fn.run();
            passed++;
            System.out.println("[PASS] " + name);
        } catch (Throwable t) {
            failed++;
            System.out.println("[FAIL] " + name + ": " + t.getMessage());
        }
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    public static void main(String[] args) {
        run("EventBus delivers exact, wildcard, and global subscriptions", () -> {
            List<String> log = new ArrayList<>();
            try (EventBus bus = new EventBus()) {
                bus.subscribe("order.created", e -> log.add("exact:" + e.getPayload()));
                bus.subscribe("order.*", e -> log.add("wild:" + e.getTopic()));
                bus.subscribe("*", e -> log.add("all:" + e.getTopic()));

                int delivered = bus.publish(new Event("order.created", "ORD-1"));
                assertEquals(3, delivered, "3 listeners notified");
                assertTrue(log.contains("exact:ORD-1"), "exact match");
                assertTrue(log.contains("wild:order.created"), "wildcard match");
                assertTrue(log.contains("all:order.created"), "global match");
            }
        });

        run("EventBus unsubscribe stops further delivery and dead events trigger fallback", () -> {
            List<String> received = new ArrayList<>();
            List<String> dead = new ArrayList<>();
            try (EventBus bus = new EventBus()) {
                Subscription sub = bus.subscribe("user.updated", e -> received.add(String.valueOf(e.getPayload())));
                bus.onDeadEvent(e -> dead.add(e.getTopic()));

                bus.publish(new Event("user.updated", "u1"));
                assertTrue(sub.isActive(), "active before cancel");
                sub.cancel();
                assertTrue(!sub.isActive(), "inactive after cancel");

                int count = bus.publish(new Event("user.updated", "u2"));
                assertEquals(0, count, "no active subscribers");
                assertEquals(Collections.singletonList("u1"), received, "only first event received");
                assertEquals(Collections.singletonList("user.updated"), dead, "dead event captured");
            }
        });

        run("EventBus publishAsync executes listeners concurrently", () -> {
            List<String> seen = Collections.synchronizedList(new ArrayList<>());
            try (EventBus bus = new EventBus()) {
                bus.subscribe("job.done", e -> seen.add("L1:" + e.getPayload()));
                bus.subscribe("job.done", e -> seen.add("L2:" + e.getPayload()));

                int count = bus.publishAsync(new Event("job.done", "42")).get(2, TimeUnit.SECONDS);
                assertEquals(2, count, "async delivery count");
                assertTrue(seen.containsAll(Arrays.asList("L1:42", "L2:42")), "both async listeners ran");
            }
        });

        run("TaskScheduler executes one-shot delayed job", () -> {
            CountDownLatch latch = new CountDownLatch(1);
            try (TaskScheduler scheduler = new TaskScheduler(2)) {
                ScheduledJob job = scheduler.scheduleOnce("delayed-ping", 25, latch::countDown);
                assertTrue(latch.await(2, TimeUnit.SECONDS), "one-shot ran within timeout");
                assertEquals(1, job.getExecutionCount(), "executed once");
            }
        });

        run("TaskScheduler runs periodic job and supports cancellation and error isolation", () -> {
            CountDownLatch latch = new CountDownLatch(3);
            AtomicInteger errors = new AtomicInteger(0);
            try (TaskScheduler scheduler = new TaskScheduler(2, (name, err) -> errors.incrementAndGet())) {
                ScheduledJob periodic = scheduler.scheduleAtFixedRate("ticker", 0, 20, () -> {
                    latch.countDown();
                    if (latch.getCount() == 1) {
                        throw new RuntimeException("transient failure");
                    }
                });
                assertTrue(latch.await(2, TimeUnit.SECONDS), "periodic job ticked 3 times");
                assertTrue(scheduler.cancelJob("ticker"), "cancelJob returns true");
                assertTrue(periodic.isCancelled(), "job marked cancelled");
                assertTrue(periodic.getExecutionCount() >= 3, "at least 3 runs");
                assertTrue(errors.get() >= 1, "error handler caught exception without killing schedule");
            }
        });

        System.out.println("\nSummary: " + passed + " passed, " + failed + " failed");
        if (failed > 0) {
            System.exit(1);
        }
    }
}
