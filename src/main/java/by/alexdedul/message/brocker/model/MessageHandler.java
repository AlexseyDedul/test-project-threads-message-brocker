package by.alexdedul.message.brocker.model;

@FunctionalInterface
public interface MessageHandler {
    void onMessage(Delivery delivery) throws Exception;
}
