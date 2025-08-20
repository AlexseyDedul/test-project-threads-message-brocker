package by.alexdedul.message.brocker.model;

public record Message(String id, String topic, String payload, long ts) {
}
