package com.pszewczykpl;

import com.pszewczykpl.events.Event;
import com.pszewczykpl.events.EventBus;
import com.pszewczykpl.scheduler.ScheduledJob;
import com.pszewczykpl.scheduler.TaskScheduler;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public final class Main {

    private Main() {
    }

    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== Java 11 EventBus & TaskScheduler Demo ===");
        CountDownLatch ticks = new CountDownLatch(3);

        try (EventBus bus = new EventBus(); TaskScheduler scheduler = new TaskScheduler(2)) {
            bus.subscribe("metrics.*", event -> {
                System.out.println("[metrics.*] " + event.getTopic() + " -> " + event.getPayload());
                ticks.countDown();
            });
            bus.onDeadEvent(event -> System.out.println("[DEAD] " + event));

            ScheduledJob heartbeat = scheduler.scheduleAtFixedRate("heartbeat", 10, 40, () ->
                    bus.publish(new Event("metrics.heartbeat", "alive")));

            bus.publish(new Event("unhandled.topic", "no subscribers"));
            ticks.await(1, TimeUnit.SECONDS);
            heartbeat.cancel();
            System.out.println("Heartbeat executions: " + heartbeat.getExecutionCount());
        }
    }
}
