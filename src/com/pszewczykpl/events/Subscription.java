package com.pszewczykpl.events;

/**
 * Handle returned when subscribing to an EventBus, allowing clean unsubscription.
 */
public interface Subscription {
    void cancel();
    boolean isActive();
}
