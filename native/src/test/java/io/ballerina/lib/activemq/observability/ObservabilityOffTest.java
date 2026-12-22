/*
 * Copyright (c) 2026, WSO2 LLC. (http://www.wso2.com)
 *
 * WSO2 LLC. licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.ballerina.lib.activemq.observability;

import io.ballerina.runtime.observability.ObserveUtils;
import jakarta.jms.Connection;
import jakarta.jms.Destination;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

import java.lang.reflect.Proxy;
import java.util.List;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

/**
 * With observability off, as by default, the hooks in the connector's calls do nothing: they don't touch the JMS
 * objects (each proxy here fails on any call) or need an environment. The Ballerina tests run with it on.
 */
public class ObservabilityOffTest {

    private static final Destination QUEUE = new ActiveMQQueue("orders");
    private static final EventSource SOURCE = EventSource.client(QUEUE);

    private final Connection connection = untouched(Connection.class);
    private final Session session = untouched(Session.class);
    private final MessageConsumer consumer = untouched(MessageConsumer.class);

    @BeforeClass
    public void observabilityIsOff() {
        assertFalse(ObserveUtils.isObservabilityEnabled());
    }

    @Test
    public void metricsRecordNothing() throws JMSException {
        ActiveMQTextMessage message = message();
        ActiveMQMetricsUtil.recordReceived(connection, SOURCE, message, true);
        ActiveMQMetricsUtil.recordAccepted(connection, SOURCE, message);
        ActiveMQMetricsUtil.recordPublished(connection, QUEUE, message, null);
        ActiveMQMetricsUtil.recordDataBinding(connection, SOURCE, 1, false);
        assertNull(ActiveMQMetricsUtil.handlerStarted(connection, SOURCE));
        ActiveMQMetricsUtil.handlerFinished(null);
    }

    @Test
    public void aSentMessageGetsNoTraceContext() throws JMSException {
        ActiveMQTextMessage message = message();
        ActiveMQTracingUtil.traceClientCall(null, connection, QUEUE);
        ActiveMQTracingUtil.traceSend(null, QUEUE, message);
        ActiveMQTracingUtil.traceSent(null, message);
        ActiveMQTracingUtil.traceSendOutcome(null, null, false);
        assertFalse(message.getPropertyNames().hasMoreElements());
        assertTrue(ActiveMQTracingUtil.sendLinks(null, QUEUE, message).isEmpty());
    }

    @Test
    public void aReceivedMessageIsNotTracked() throws JMSException {
        ActiveMQTextMessage message = message();
        ActiveMQTracingUtil.traceCallerCall(null, connection, "orders");
        ActiveMQTracingUtil.traceReceive(null, session, QUEUE, message, false);
        ActiveMQTracingUtil.traceResult(null, null);
        ActiveMQSettlementUtil.trackDelivery(session, consumer, SOURCE, message);
        assertTrue(ActiveMQSettlementUtil.scope(session).isEmpty());
        assertEquals(ActiveMQSettlementUtil.settleRolledBack(session, consumer, SOURCE, message, "none"), List.of());
        assertEquals(ActiveMQSettlementUtil.releaseUnsettled(session), List.of());
    }

    @Test
    public void aTransactionsSendsAreNotRecorded() throws JMSException {
        ActiveMQTransactionTrace trace = new ActiveMQTransactionTrace("client", false);
        trace.recordSend(null, QUEUE, message());
        trace.finish(null, true, ActiveMQTransactionTrace.Outcome.COMMITTED, null);
    }

    @Test
    public void connectionsAreNotObserved() {
        ActiveMQConnectionObserver.connectionCreated(connection, "client");
        ActiveMQConnectionObserver.connectionStarted(connection, "client");
        ActiveMQConnectionObserver.bufferStarted(connection, SOURCE, consumer);
        ActiveMQConnectionObserver.connectionClosed(connection);
    }

    private static ActiveMQTextMessage message() throws JMSException {
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setText("order");
        return message;
    }

    // A JMS object that can only be used as a key: any JMS operation on it fails the test.
    private static <T> T untouched(Class<T> type) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
                (proxy, method, args) -> switch (method.getName()) {
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "toString" -> type.getSimpleName();
                    default -> throw new AssertionError("Unexpected JMS operation: " + method.getName());
                }));
    }
}
