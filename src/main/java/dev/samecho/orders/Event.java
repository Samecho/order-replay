package dev.samecho.orders;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

record Event(String id, String shop, Kind kind, long occurredAt, long cents) {
    enum Kind { PAYMENT, REFUND }

    private static final ObjectMapper JSON = new ObjectMapper();

    Event {
        if (id == null || id.isBlank() || shop == null || !shop.matches("[a-z0-9-]+")
                || kind == null || occurredAt < 0 || occurredAt > 253402300799999L || cents <= 0) {
            throw new IllegalArgumentException("invalid payment or refund event");
        }
    }

    static Event parse(String value) {
        try {
            return JSON.readValue(value, Event.class);
        } catch (JsonProcessingException error) {
            throw new IllegalArgumentException("invalid order event JSON", error);
        }
    }

    String json() throws JsonProcessingException {
        return JSON.writeValueAsString(this);
    }

    long signedCents() {
        return kind == Kind.REFUND ? -cents : cents;
    }
}
