package by.alexdedul.message.brocker.model;

public interface Broker extends AutoCloseable{
    void createTopic(String topic, int capacity);

    String publish(String topic, String payload);

    Subscription subscribe(String topic, String groupId, MessageHandler handler, SubscribeOptions options);

    record SubscribeOptions(long visibilityTimeoutMills){
        public static SubscribeOptions ofSeconds(long seconds) {
            return new SubscribeOptions(seconds * 1000);
        }

        public static  final SubscribeOptions DEFAULT = new SubscribeOptions(5000);
    }

    interface Subscription extends AutoCloseable{
        void close() throws Exception;
    }
}
