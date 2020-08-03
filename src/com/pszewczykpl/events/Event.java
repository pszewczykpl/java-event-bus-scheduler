package com.pszewczykpl.events;

import java.time.Instant;
import java.util.Objects;

/**
 * Immutable domain event carrying a topic name, payload, and creation timestamp.
 */
public final class Event {
    private final String topic;
    private final Object payload;
    private final Instant timestamp;

    public Event(String topic, Object payload) {
        if (topic == null || topic.trim().isEmpty()) {
            throw new IllegalArgumentException("Event topic must not be empty");
        }
        this.topic = topic.trim();
        this.payload = payload;
        this.timestamp = Instant.now();
    }

    public String getTopic() {
        return topic;
    }

    public Object getPayload() {
        return payload;
    }

    public Instant getTimestamp() {
        return timestamp;
    }

    @Override
    public String toString() {
        return "Event{topic='" + topic + "', payload=" + Objects.toString(payload) + "}";
    }
}
