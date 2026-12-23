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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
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
        AtomicBoolean published = new AtomicBoolean();

        JMSException result = expectThrows(JMSException.class,
                () -> Listener.completeAttachment(receiver, consumer, session, () -> {
                    published.set(true);
                    return true;
                }, () -> published.set(false)));

        assertSame(result, registrationFailure);
        assertFalse(published.get());
        assertEquals(closeOrder, List.of("consumer", "session"));
    }

    @Test
    public void aServiceIsPublishedBeforeItConsumes() throws Exception {
        // Consuming can deliver a message at once, and its onMessage may detach the service.
        List<String> order = new ArrayList<>();
        MessageReceiver receiver = new MessageReceiver(null, null, null) {
            @Override
            public void consume() {
                order.add("consume");
            }
        };

        Listener.completeAttachment(receiver, null, null, () -> order.add("publish"),
                () -> order.add("unpublish"));

        assertEquals(order, List.of("publish", "consume"));
    }

    @Test
    public void aFailedAttachmentPutsBackTheEarlierRegistration() {
        Map<String, Object> nativeData = new HashMap<>();
        BObject service = serviceWith(nativeData);
        new Listener.Registration(service, "service 1", "receiver 1").publish();
        Listener.Registration failed = new Listener.Registration(service, "service 2", "receiver 2");

        failed.publish();
        failed.undo();

        assertEquals(nativeData, Map.of(Listener.NATIVE_SERVICE, "service 1",
                Listener.NATIVE_RECEIVER, "receiver 1"));
    }

    @Test
    public void aFailedAttachmentKeepsTheRegistrationOfAnotherListener() {
        Map<String, Object> nativeData = new HashMap<>();
        BObject service = serviceWith(nativeData);
        Listener.Registration failed = new Listener.Registration(service, "service 1", "receiver 1");

        failed.publish();
        new Listener.Registration(service, "service 2", "receiver 2").publish();
        failed.undo();

        assertEquals(nativeData, Map.of(Listener.NATIVE_SERVICE, "service 2",
                Listener.NATIVE_RECEIVER, "receiver 2"));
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

    private static BObject serviceWith(Map<String, Object> nativeData) {
        return (BObject) Proxy.newProxyInstance(BObject.class.getClassLoader(), new Class<?>[] {BObject.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getNativeData" -> nativeData.get((String) args[0]);
                    case "addNativeData" -> {
                        nativeData.put((String) args[0], args[1]);
                        yield null;
                    }
                    default -> throw new AssertionError("Unexpected operation: " + method.getName());
                });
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
