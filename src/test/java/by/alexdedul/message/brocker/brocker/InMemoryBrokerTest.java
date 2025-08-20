package by.alexdedul.message.brocker.brocker;

import by.alexdedul.message.brocker.model.Broker;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class InMemoryBrokerTest {

    @Test
    void successWorking() throws Exception{
        final String topicName = "orders";

        AtomicInteger ackA = new AtomicInteger();
        AtomicInteger ackB = new AtomicInteger();
        AtomicInteger nackB = new AtomicInteger();

        CountDownLatch allAcks = new CountDownLatch(6);

        Map<String, AtomicInteger> attemptsByMsgId = new ConcurrentHashMap<>();

        try(Broker brocker = new InMemoryBroker()) {
            brocker.createTopic(topicName, 100);

            Broker.Subscription subOptA = brocker.subscribe(topicName, "robot-A", delivery ->
            {
                ackA.incrementAndGet();
                allAcks.countDown();
                delivery.ack();
            }, Broker.SubscribeOptions.ofSeconds(3));

            Broker.Subscription subOptB = brocker.subscribe(topicName, "robot-B", delivery ->
            {
               var msg = delivery.getMessage();
               var payload = msg.payload();

               if(payload.contains("fail")){
                   int n = attemptsByMsgId.computeIfAbsent(msg.id(), k -> new AtomicInteger())
                           .incrementAndGet();

                   if(n == 1){
                       delivery.nack();
                       nackB.incrementAndGet();
                       return;
                   }
               }

               ackB.incrementAndGet();
               allAcks.countDown();
               delivery.ack();
            }, Broker.SubscribeOptions.ofSeconds(2));

            brocker.publish(topicName, "pick BIN-1");
            brocker.publish(topicName, "deliver ST-7");
            brocker.publish(topicName, "fail please");

            boolean complete = allAcks.await(5, TimeUnit.SECONDS);

            subOptA.close();
            subOptB.close();

            assertTrue(complete);
            assertEquals(3, ackA.get());
            assertEquals(3, ackB.get());
            assertTrue(nackB.get() >= 1);
        }
    }
}