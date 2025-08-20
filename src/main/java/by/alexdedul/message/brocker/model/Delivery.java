package by.alexdedul.message.brocker.model;

public final class Delivery {
    private final Message message;
    private final Runnable ack;
    private final Runnable nack;

    public Delivery(Message message, Runnable ack, Runnable nack) {
        this.message = message;
        this.ack = ack;
        this.nack = nack;
    }

    public Message getMessage() {
        return message;
    }

    public void ack() {
        ack.run();
    }

    public void nack() {
        nack.run();
    }
}
