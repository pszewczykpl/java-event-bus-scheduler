package com.pszewczykpl.events;

@FunctionalInterface
public interface EventListener {
    void onEvent(Event event);
}
