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
}
