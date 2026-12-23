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

import io.ballerina.runtime.api.values.BObject;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import org.apache.activemq.command.ActiveMQQueue;
import org.testng.annotations.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

public class ListenerTest {
    @Test
    public void failedPostStartRegistrationClosesResourcesAndUnpublishes() {
        List<String> closeOrder = new ArrayList<>();
        MessageConsumer consumer = closeTrackingProxy(MessageConsumer.class, "consumer", closeOrder);
        Session session = closeTrackingProxy(Session.class, "session", closeOrder);
        JMSException registrationFailure = new JMSException("registration failed");
        MessageReceiver receiver = new MessageReceiver(session, consumer, null) {
            @Override
            public void consume() throws JMSException {
                throw registrationFailure;
            }
        };
        BObject listener = startedListener();

        JMSException result = expectThrows(JMSException.class, () -> Listener.completeAttachment(listener,
                new Listener.Attachment(objectWith(Map.of()), receiver), consumer, session));

        assertSame(result, registrationFailure);
        assertEquals(listener.getNativeData(Listener.NATIVE_ATTACHMENTS), List.of());
        assertEquals(closeOrder, List.of("consumer", "session"));
    }

    @Test
    public void aServiceIsAttachedBeforeItConsumes() throws Exception {
        // Consuming can deliver a message at once, and its onMessage may detach the service.
        BObject listener = startedListener();
        List<Object> attachedWhenConsuming = new ArrayList<>();
        MessageReceiver receiver = new MessageReceiver(null, null, null) {
            @Override
            public void consume() {
                attachedWhenConsuming.addAll((List<?>) listener.getNativeData(Listener.NATIVE_ATTACHMENTS));
            }
        };
        Listener.Attachment attachment = new Listener.Attachment(objectWith(Map.of()), receiver);

        Listener.completeAttachment(listener, attachment, null, null);

        assertEquals(attachedWhenConsuming, List.of(attachment));
    }

    @Test
    public void detachingStopsTheReceiverOfThatListenerOnly() throws Exception {
        List<String> stopped = new ArrayList<>();
        BObject service = objectWith(Map.of());
        BObject first = startedListener();
        BObject second = startedListener();
        Listener.completeAttachment(first, new Listener.Attachment(service, receiver("first", stopped, null)),
                null, null);
        Listener.completeAttachment(second, new Listener.Attachment(service, receiver("second", stopped, null)),
                null, null);

        assertNull(Listener.detach(first, service));
        assertEquals(stopped, List.of("first"));
        assertNull(Listener.detach(second, service));
        assertEquals(stopped, List.of("first", "second"));
    }

    @Test
    public void overlappingFailedAttachmentsKeepTheEarlierOne() throws Exception {
        List<String> stopped = new ArrayList<>();
        BObject service = objectWith(Map.of());
        BObject working = startedListener();
        BObject outer = startedListener();
        BObject inner = startedListener();
        Listener.completeAttachment(working, new Listener.Attachment(service, receiver("working", stopped, null)),
                null, null);
        // The inner attachment starts while the outer one is consuming, and fails only after the outer one has.
        CountDownLatch innerConsuming = new CountDownLatch(1);
        CountDownLatch outerFailed = new CountDownLatch(1);
        CompletableFuture<Void> innerAttach = CompletableFuture.runAsync(() -> expectThrows(JMSException.class,
                () -> attachFailing(inner, service, stopped, () -> {
                    innerConsuming.countDown();
                    await(outerFailed);
                })));
        expectThrows(JMSException.class, () -> attachFailing(outer, service, stopped, () -> await(innerConsuming)));
        outerFailed.countDown();
        innerAttach.get(10, TimeUnit.SECONDS);

        assertNull(Listener.detach(working, service));
        assertEquals(stopped, List.of("working"));
        assertEquals(outer.getNativeData(Listener.NATIVE_ATTACHMENTS), List.of());
        assertEquals(inner.getNativeData(Listener.NATIVE_ATTACHMENTS), List.of());
    }

    @Test
    public void destinationOptionStartsTheQueryString() {
        assertEquals(Listener.withDestinationOption("orders", "consumer.exclusive=true"),
                "orders?consumer.exclusive=true");
    }

    @Test
    public void destinationOptionKeepsExistingOptions() {
        String name = Listener.withDestinationOption("orders?consumer.prefetchSize=1", "consumer.exclusive=true");

        assertEquals(name, "orders?consumer.prefetchSize=1&consumer.exclusive=true");
        // ActiveMQ reads only the options after the last '?', so a second '?' would drop the existing ones.
        assertEquals(new ActiveMQQueue(name).getOptions(),
                Map.of("consumer.prefetchSize", "1", "consumer.exclusive", "true"));
    }

    @Test
    public void destinationOptionReplacesAnExistingExclusiveOption() {
        String name = Listener.withDestinationOption("orders?consumer.exclusive=false&consumer.prefetchSize=1",
                "consumer.exclusive=true");

        assertEquals(name, "orders?consumer.prefetchSize=1&consumer.exclusive=true");
        assertEquals(new ActiveMQQueue(name).getOptions(),
                Map.of("consumer.prefetchSize", "1", "consumer.exclusive", "true"));
    }

    @Test
    public void destinationOptionReplacesAnOptionForTheSameSetter() {
        // ActiveMQ sets consumer.Exclusive through setExclusive too.
        assertEquals(Listener.withDestinationOption("orders?consumer.Exclusive=false&consumer.dispatchAsync=true",
                "consumer.exclusive=true"), "orders?consumer.dispatchAsync=true&consumer.exclusive=true");
        // A different prefix or property is a different option.
        assertEquals(Listener.withDestinationOption("orders?Consumer.exclusive=false&consumer.exclusives=1",
                "consumer.exclusive=true"),
                "orders?Consumer.exclusive=false&consumer.exclusives=1&consumer.exclusive=true");
    }

    private static BObject startedListener() {
        return objectWith(Map.of(Listener.LISTENER_STARTED, true,
                Listener.NATIVE_ATTACHMENTS, Collections.synchronizedList(new ArrayList<>())));
    }

    private static BObject objectWith(Map<String, Object> nativeData) {
        return (BObject) Proxy.newProxyInstance(BObject.class.getClassLoader(), new Class<?>[] {BObject.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getNativeData" -> nativeData.get((String) args[0]);
                    case "equals" -> proxy == args[0];
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "toString" -> "object";
                    default -> throw new AssertionError("Unexpected operation: " + method.getName());
                });
    }

    private static void attachFailing(BObject listener, BObject service, List<String> stopped, Runnable consuming)
            throws JMSException {
        Listener.completeAttachment(listener,
                new Listener.Attachment(service, receiver("failed", stopped, consuming)), null, null);
    }

    // A receiver that records its stop. With an action, consuming runs it and then fails.
    private static MessageReceiver receiver(String name, List<String> stopped, Runnable failingConsume) {
        return new MessageReceiver(null, null, null) {
            @Override
            public void consume() throws JMSException {
                if (failingConsume != null) {
                    failingConsume.run();
                    throw new JMSException("registration failed");
                }
            }

            @Override
            public boolean stop() {
                stopped.add(name);
                return false;
            }
        };
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private static <T> T closeTrackingProxy(Class<T> type, String name, List<String> closeOrder) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
                (proxy, method, args) -> {
                    if ("close".equals(method.getName())) {
                        closeOrder.add(name);
                        return null;
                    }
                    throw new AssertionError("Unexpected JMS operation: " + method.getName());
                }));
    }
}
