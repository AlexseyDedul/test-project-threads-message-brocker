package by.alexdedul.message.brocker.brocker;

import by.alexdedul.message.brocker.model.Broker;
import by.alexdedul.message.brocker.model.Delivery;
import by.alexdedul.message.brocker.model.Message;
import by.alexdedul.message.brocker.model.MessageHandler;

import java.time.Clock;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

public class InMemoryBroker implements Broker {

    private static final class Topic{
        final String name;
        final int capacityPerGroup;
        final ConcurrentHashMap<String, ArrayBlockingQueue<Message>> groupQueues = new ConcurrentHashMap<>();

        Topic(String name, int capacityPerGroup){
            this.name = name;
            this.capacityPerGroup = capacityPerGroup;
        }

        ArrayBlockingQueue<Message> ensureGroup(String groupId){
            return groupQueues.computeIfAbsent(groupId, k -> new ArrayBlockingQueue<>(capacityPerGroup));
        }
        Collection<ArrayBlockingQueue<Message>> allGroupQueues(){
            return groupQueues.values();
        }
    }

    private final ConcurrentHashMap<String, Topic> topics = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1, runnable -> {
        Thread thread = new Thread(runnable, "requeue-scheduler");
        thread.setDaemon(true);
        return thread;
    });

    private final Clock clock =  Clock.systemUTC();
    private final AtomicLong msgSeq = new AtomicLong();

    @Override
    public void createTopic(String topic, int capacity) {
        topics.computeIfAbsent(Objects.requireNonNull(topic), k -> new Topic(topic, capacity));
    }

    @Override
    public String publish(String topicName, String payload) {

        Topic topic = topics.get(topicName);
        if (topic == null) throw new IllegalArgumentException("Topic not found: " + topicName);

        String id = Long.toHexString(msgSeq.incrementAndGet());
        Message msg = new Message(id, topicName, payload, clock.millis());

        List<ArrayBlockingQueue<Message>> successed = new ArrayList<>();
        for(ArrayBlockingQueue<Message> queue : topic.allGroupQueues()){
            if(queue.offer(msg)){
                successed.add(queue);
            }else{
                for(ArrayBlockingQueue<Message> succsess : successed){
                    succsess.remove(msg);
                }
                throw new RejectedExecutionException("Queue is full");
            }
        }
        return id;
    }

    @Override
    public Subscription subscribe(String topicName, String groupId, MessageHandler handler, SubscribeOptions options) {

        Topic topic = topics.get(topicName);
        if (topic == null) throw new IllegalArgumentException("Topic not found: " + topicName);

        ArrayBlockingQueue<Message> queue = topic.ensureGroup(groupId);

        ConsumerWorker worker = new ConsumerWorker(queue, handler, options == null ? SubscribeOptions.DEFAULT : options, scheduler);
        worker.start();

        return worker::stop;
    }

    @Override
    public void close() throws Exception {
        scheduler.shutdown();
    }

    private final class ConsumerWorker {
        private final ArrayBlockingQueue<Message> queue;
        private final MessageHandler messageHandler;
        private final long visibilityMillis;
        private final ScheduledExecutorService scheduler;

        private final ConcurrentHashMap<Long, Inflight> inflight = new ConcurrentHashMap<>();
        private final AtomicLong deliverySeq = new AtomicLong();
        private volatile boolean running = true;
        private final Thread consumerThread;

        private static final class Inflight {
            final Message message;
            final ScheduledFuture<?> timeoutTask;
            Inflight(Message message, ScheduledFuture<?> timeoutTask) {
                this.message = message;
                this.timeoutTask = timeoutTask;
            }
        }

        public ConsumerWorker(ArrayBlockingQueue<Message> queue,
                              MessageHandler messageHandler,
                              Broker.SubscribeOptions opts,
                              ScheduledExecutorService scheduler) {
            this.queue = queue;
            this.messageHandler = messageHandler;
            this.visibilityMillis = opts.visibilityTimeoutMills();
            this.scheduler = scheduler;
            this.consumerThread = new Thread(this::loop, "consumer-" + System.identityHashCode(this));
        }

        void start(){
            consumerThread.start();
        }

        void stop(){
            running = false;
            consumerThread.interrupt();

            // cancel all invisable and return to queue
            for(Map.Entry<Long, Inflight> inflightEntry : inflight.entrySet()){
                Inflight inf = inflightEntry.getValue();
                inf.timeoutTask.cancel(false);
                queue.offer(inf.message);
            }
            inflight.clear();
        }

        private void loop(){
            while(running){
                try {
                    Message msg = queue.poll(200, TimeUnit.MILLISECONDS);
                    if(msg == null) continue;

                    long deliveryId = deliverySeq.incrementAndGet();

                    ScheduledFuture<?> timeout = scheduler.schedule(() -> {
                        Inflight removed = inflight.remove(deliveryId);
                        if(removed != null){
                            queue.offer(removed.message);
                        }
                    },  visibilityMillis, TimeUnit.MILLISECONDS);

                    inflight.put(deliveryId, new Inflight(msg, timeout));

                    Delivery delivery = new Delivery(
                            msg,
                            () -> ack(deliveryId),
                            () -> nack(deliveryId));

                    try{
                        messageHandler.onMessage(delivery);
                    }catch (Throwable throwable){
                        nack(deliveryId);
                    }
                }catch (InterruptedException e){
                    Thread.currentThread().interrupt();
                }
            }
        }

        private void ack(long deliveryId) {
            Inflight inf = inflight.remove(deliveryId);
            if(inf != null){
                inf.timeoutTask.cancel(false);
            }
        }
        private void nack(long deliveryId) {
            Inflight inf = inflight.remove(deliveryId);
            if(inf != null){
                inf.timeoutTask.cancel(true);
                scheduler.schedule(() -> queue.offer(inf.message),
                        visibilityMillis, TimeUnit.MILLISECONDS);
            }
        }
    }
}
