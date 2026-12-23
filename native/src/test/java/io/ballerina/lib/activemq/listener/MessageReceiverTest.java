/*
 * Copyright (c) 2026, WSO2 LLC. (http://www.wso2.com)
 *
 * WSO2 LLC. licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.ballerina.lib.activemq.listener;

import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import org.testng.annotations.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

public class MessageReceiverTest {

    @Test(timeOut = 20000)
    public void stoppingFromItsOwnDeliveryDoesntWaitForTheClose() throws Exception {
        CountDownLatch deliveryReturned = new CountDownLatch(1);
        CountDownLatch closed = new CountDownLatch(1);
        // As in ActiveMQ, closing the consumer waits for the delivery in progress to return.
        MessageConsumer consumer = consumer(() -> {
            deliveryReturned.await();
            closed.countDown();
        });
        MessageReceiver receiver = new MessageReceiver(session(), consumer, null);

        long start = System.nanoTime();
        receiver.whileDelivering(() -> {
            try {
                assertTrue(receiver.stop(), "a stop from its own delivery should close later");
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        });
        long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        deliveryReturned.countDown();

        assertTrue(elapsedMillis < 5000, "stop waited for its own delivery: " + elapsedMillis + " ms");
        assertTrue(closed.await(5, TimeUnit.SECONDS), "the consumer wasn't closed after the delivery returned");
    }

    @Test(timeOut = 20000)
    public void stoppingFromElsewhereWaitsForTheClose() throws Exception {
        CountDownLatch closed = new CountDownLatch(1);
        MessageConsumer consumer = consumer(() -> {
            Thread.sleep(200);
            closed.countDown();
        });
        MessageReceiver receiver = new MessageReceiver(session(), consumer, null);

        boolean closesLater = receiver.stop();

        assertFalse(closesLater, "a stop from elsewhere should wait for the close");
        assertEquals(closed.getCount(), 0L);
    }

    @Test(timeOut = 20000)
    public void aStoppedReceiverDoesntStartConsuming() throws Exception {
        List<Object> listeners = new ArrayList<>();
        MessageConsumer consumer = (MessageConsumer) Proxy.newProxyInstance(MessageConsumer.class.getClassLoader(),
                new Class<?>[] {MessageConsumer.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "setMessageListener" -> {
                        listeners.add(args[0]);
                        yield null;
                    }
                    case "close" -> null;
                    default -> throw new AssertionError("Unexpected JMS operation: " + method.getName());
                });
        MessageReceiver receiver = new MessageReceiver(session(), consumer, null);

        // Detached after a starting listener copied its receivers.
        receiver.stop();
        receiver.consume();

        // Only the stop cleared the listener; nothing registered it again.
        assertEquals(listeners, Collections.singletonList(null));
    }

    // As in ActiveMQ, registering the listener waits for a message that is being delivered meanwhile.
    @Test(timeOut = 20000)
    public void stoppingFromADeliveryDoesntWaitForTheRegistration() throws Exception {
        List<String> calls = Collections.synchronizedList(new ArrayList<>());
        AtomicReference<Throwable> stopFailure = new AtomicReference<>();
        MessageReceiver[] receiver = new MessageReceiver[1];
        MessageConsumer consumer = registeringConsumer(calls, () -> {
            Thread delivery = new Thread(() -> receiver[0].whileDelivering(() -> {
                try {
                    assertTrue(receiver[0].stop());
                } catch (Throwable t) {
                    stopFailure.set(t);
                }
            }));
            delivery.start();
            delivery.join(5000);
            assertFalse(delivery.isAlive(), "the stop waited for the registration");
        });
        receiver[0] = new MessageReceiver(session(), consumer, null);

        receiver[0].consume();
        receiver[0].awaitDeferredClose();

        assertNull(stopFailure.get());
        assertEquals(calls, List.of("register", "clear", "registered", "close"));
    }

    @Test(timeOut = 20000)
    public void stoppingFromElsewhereClearsTheListenerOnceRegistered() throws Exception {
        List<String> calls = Collections.synchronizedList(new ArrayList<>());
        MessageReceiver[] receiver = new MessageReceiver[1];
        CountDownLatch stopped = new CountDownLatch(1);
        MessageConsumer consumer = registeringConsumer(calls, () -> {
            new Thread(() -> {
                try {
                    receiver[0].stop();
                    stopped.countDown();
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            }).start();
            assertFalse(stopped.await(300, TimeUnit.MILLISECONDS), "the stop should wait for the registration");
        });
        receiver[0] = new MessageReceiver(session(), consumer, null);

        receiver[0].consume();

        assertTrue(stopped.await(5, TimeUnit.SECONDS));
        assertEquals(calls, List.of("register", "registered", "clear", "close"));
    }

    @Test(timeOut = 20000)
    public void aConsumerThatFailsToCloseDoesntLeaveTheSessionOpen() {
        AtomicBoolean sessionClosed = new AtomicBoolean();
        List<Exception> reported = new ArrayList<>();
        JMSException consumerFailure = new JMSException("consumer close failed");
        MessageConsumer consumer = consumer(() -> {
            throw consumerFailure;
        });
        MessageReceiver receiver = new MessageReceiver(session(() -> sessionClosed.set(true)), consumer, null) {
            @Override
            void reportCloseFailure(Exception e) {
                reported.add(e);
            }
        };

        JMSException result = expectThrows(JMSException.class, receiver::stop);

        assertSame(result.getCause(), consumerFailure);
        assertTrue(sessionClosed.get(), "the session should be closed even if the consumer's close failed");
        assertTrue(receiver.isCloseCompleted());
        assertEquals(reported, List.of(consumerFailure));
    }

    @FunctionalInterface
    private interface Close {
        void run() throws Exception;
    }

    private static MessageConsumer registeringConsumer(List<String> calls, Close whileRegistering) {
        return (MessageConsumer) Proxy.newProxyInstance(MessageConsumer.class.getClassLoader(),
                new Class<?>[] {MessageConsumer.class}, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "setMessageListener" -> {
                            if (args[0] == null) {
                                calls.add("clear");
                            } else {
                                calls.add("register");
                                whileRegistering.run();
                                calls.add("registered");
                            }
                        }
                        case "close" -> calls.add("close");
                        default -> throw new AssertionError("Unexpected JMS operation: " + method.getName());
                    }
                    return null;
                });
    }

    private static MessageConsumer consumer(Close close) {
        return (MessageConsumer) Proxy.newProxyInstance(MessageConsumer.class.getClassLoader(),
                new Class<?>[] {MessageConsumer.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "setMessageListener" -> null;
                    case "close" -> {
                        close.run();
                        yield null;
                    }
                    default -> throw new AssertionError("Unexpected JMS operation: " + method.getName());
                });
    }

    // A session that can be closed and used as a key.
    private static Session session() {
        return session(() -> { });
    }

    private static Session session(Close close) {
        return (Session) Proxy.newProxyInstance(Session.class.getClassLoader(), new Class<?>[] {Session.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "toString" -> "session";
                    case "close" -> {
                        close.run();
                        yield null;
                    }
                    default -> throw new AssertionError("Unexpected JMS operation: " + method.getName());
                });
    }
}
