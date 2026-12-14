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

import io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.ServerEndpoint;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageFormatException;
import org.apache.activemq.command.ActiveMQBytesMessage;
import org.apache.activemq.command.ActiveMQMapMessage;
import org.apache.activemq.command.ActiveMQObjectMessage;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTempQueue;
import org.apache.activemq.command.ActiveMQTempTopic;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.apache.activemq.command.ActiveMQTopic;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

public class ActiveMQObservabilityUtilTest {

    private static final String TRACEPARENT = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    @DataProvider
    public Object[][] remoteAddresses() {
        return new Object[][] {
                // As TcpTransport.getRemoteAddress formats them; the SSL transport inherits it.
                {"tcp://127.0.0.1:61616", "127.0.0.1", "61616"},
                {"tcp://10.0.0.5:61617", "10.0.0.5", "61617"},
                {"tcp://0:0:0:0:0:0:0:1:61616", "0:0:0:0:0:0:0:1", "61616"},
                {"tcp://fe80:0:0:0:0:0:0:1%eth0:61616", "fe80:0:0:0:0:0:0:1%eth0", "61616"},
                {"vm://localhost", "localhost", "none"},
                {"", "none", "none"},
                {null, "none", "none"},
        };
    }

    @Test(dataProvider = "remoteAddresses")
    public void remoteAddressIsSplitIntoAddressAndPort(String remoteAddress, String address, String port) {
        assertEquals(ActiveMQObservabilityUtil.parseRemoteAddress(remoteAddress), new ServerEndpoint(address, port));
    }

    @Test
    public void destinationTemplateDropsOptions() {
        assertEquals(ActiveMQObservabilityUtil.destinationTemplate(new ActiveMQQueue("orders?consumer.exclusive=true")),
                "orders");
        assertEquals(ActiveMQObservabilityUtil.destinationTemplate("orders?consumer.exclusive=true"), "orders");
    }

    @Test
    public void destinationTemplateKeepsWildcards() {
        assertEquals(ActiveMQObservabilityUtil.destinationTemplate(new ActiveMQTopic("orders.>")), "orders.>");
        assertEquals(ActiveMQObservabilityUtil.destinationTemplate(new ActiveMQTopic("orders.*.eu")), "orders.*.eu");
    }

    @Test
    public void temporaryDestinationsShareOneTemplate() {
        assertEquals(ActiveMQObservabilityUtil.destinationTemplate(new ActiveMQTempQueue("ID:host-1:1:1")),
                "temporary_queue");
        assertEquals(ActiveMQObservabilityUtil.destinationTemplate(new ActiveMQTempTopic("ID:host-1:1:2")),
                "temporary_topic");
        assertEquals(ActiveMQObservabilityUtil.destinationName(new ActiveMQTempQueue("ID:host-1:1:1")),
                "ID:host-1:1:1");
    }

    @Test
    public void destinationKindIsQueueOrTopic() {
        assertEquals(ActiveMQObservabilityUtil.destinationKind(new ActiveMQQueue("orders")), "queue");
        assertEquals(ActiveMQObservabilityUtil.destinationKind(new ActiveMQTempQueue("ID:host-1:1:1")), "queue");
        assertEquals(ActiveMQObservabilityUtil.destinationKind(new ActiveMQTopic("orders")), "topic");
        assertEquals(ActiveMQObservabilityUtil.destinationKind(null), "none");
    }

    @Test
    public void consumerGroupOfDurableSubscriptionIsItsName() {
        assertEquals(ActiveMQObservabilityUtil.consumerGroup("orders", "billing"), "billing");
    }

    @Test
    public void consumerGroupOfVirtualTopicConsumerIsItsGroup() {
        assertEquals(ActiveMQObservabilityUtil.consumerGroup("Consumer.A.VirtualTopic.orders", null), "A");
        assertEquals(ActiveMQObservabilityUtil.consumerGroup("Consumer.billing.VirtualTopic.orders.eu", null),
                "billing");
    }

    @Test
    public void consumerGroupIsNoneOtherwise() {
        assertEquals(ActiveMQObservabilityUtil.consumerGroup("orders", null), "none");
        assertEquals(ActiveMQObservabilityUtil.consumerGroup("orders", ""), "none");
        assertEquals(ActiveMQObservabilityUtil.consumerGroup("Consumer.A.orders", null), "none");
        assertEquals(ActiveMQObservabilityUtil.consumerGroup("Consumer..VirtualTopic.orders", null), "none");
        assertEquals(ActiveMQObservabilityUtil.consumerGroup(null, null), "none");
    }

    @Test
    public void aProducerHasNoConsumerGroup() {
        ActiveMQQueue queue = new ActiveMQQueue("Consumer.A.VirtualTopic.orders");
        assertEquals(EventSource.client(queue).consumerGroup(), "A");
        EventSource producer = EventSource.producer(queue);
        assertEquals(producer.consumerGroup(), "none");
        assertEquals(producer.type(), "client");
        assertEquals(producer.destinationTemplate(), EventSource.client(queue).destinationTemplate());
        assertEquals(producer.destinationKind(), "queue");
    }

    @Test
    public void anUnreadableTraceparentCountsAsAbsent() {
        Message message = messageWithProperties(Map.of("tracestate", "vendor=1"), Set.of("traceparent"));
        assertTrue(ActiveMQObservabilityUtil.traceContextOf(message).isEmpty());
    }

    @Test
    public void anUnreadableOptionalTraceFieldIsLeftOut() {
        String traceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        Message message = messageWithProperties(Map.of("traceparent", traceparent, "baggage", "user=1"),
                Set.of("tracestate"));
        assertEquals(ActiveMQObservabilityUtil.traceContextOf(message),
                Map.of("traceparent", traceparent, "baggage", "user=1"));
    }

    // A message with string properties, where reading any of the unreadable ones fails, as for a map property.
    private static Message messageWithProperties(Map<String, String> properties, Set<String> unreadable) {
        return (Message) Proxy.newProxyInstance(Message.class.getClassLoader(), new Class<?>[] {Message.class},
                (proxy, method, args) -> {
                    if (!"getStringProperty".equals(method.getName())) {
                        throw new AssertionError("Unexpected JMS operation: " + method.getName());
                    }
                    String name = (String) args[0];
                    if (unreadable.contains(name)) {
                        throw new MessageFormatException("Property " + name + " can't be read as a string");
                    }
                    return properties.get(name);
                });
    }

    @Test
    public void errorTypeIsNoneWithoutAnError() {
        assertEquals(ActiveMQObservabilityUtil.errorType(null), "none");
    }

    @Test
    public void traceContextIsReadFromTheMessage() throws JMSException {
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setStringProperty("traceparent", TRACEPARENT);
        message.setStringProperty("tracestate", "vendor=1");
        message.setStringProperty("baggage", "user=1");
        message.setStringProperty("orderId", "42");
        assertEquals(ActiveMQObservabilityUtil.traceContextOf(message),
                Map.of("traceparent", TRACEPARENT, "tracestate", "vendor=1", "baggage", "user=1"));
    }

    @Test
    public void traceContextIsEmptyWithoutTraceparent() throws JMSException {
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setStringProperty("tracestate", "vendor=1");
        assertTrue(ActiveMQObservabilityUtil.traceContextOf(message).isEmpty());
    }

    @Test
    public void theWholeTraceContextIsWritten() throws JMSException {
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setStringProperty("orderId", "42");
        ActiveMQObservabilityUtil.writeTraceContext(message,
                Map.of("traceparent", TRACEPARENT, "tracestate", "vendor=1", "baggage", "tenant=7"));
        assertEquals(message.getStringProperty("traceparent"), TRACEPARENT);
        assertEquals(message.getStringProperty("tracestate"), "vendor=1");
        assertEquals(message.getStringProperty("baggage"), "tenant=7");
        assertEquals(message.getStringProperty("orderId"), "42");
    }

    @Test
    public void aTraceContextTheUserSetWins() throws JMSException {
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setStringProperty("traceparent", "user value");
        ActiveMQObservabilityUtil.writeTraceContext(message,
                Map.of("traceparent", TRACEPARENT, "tracestate", "vendor=1"));
        assertEquals(message.getStringProperty("traceparent"), "user value");
        assertNull(message.getStringProperty("tracestate"));
    }

    @Test
    public void theUsersOwnBaggageIsKept() throws JMSException {
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setStringProperty("baggage", "user=1");
        ActiveMQObservabilityUtil.writeTraceContext(message,
                Map.of("traceparent", TRACEPARENT, "baggage", "runtime=1"));
        assertEquals(message.getStringProperty("traceparent"), TRACEPARENT);
        assertEquals(message.getStringProperty("baggage"), "user=1");
    }

    @Test
    public void nothingIsWrittenWithoutATraceparent() throws JMSException {
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setStringProperty("tracestate", "user=1");
        ActiveMQObservabilityUtil.writeTraceContext(message, Map.of());
        assertEquals(message.getStringProperty("tracestate"), "user=1");
        assertNull(message.getStringProperty("traceparent"));
    }

    @Test
    public void outboundTagsDescribeTheMessageBeingSent() throws JMSException {
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setText("héllo");
        message.setJMSCorrelationID("order-1");
        message.setStringProperty("JMSXGroupID", "customer-7");
        Map<String, String> tags = ActiveMQObservabilityUtil.outboundTags(
                new ActiveMQQueue("orders?consumer.exclusive=true"), message);
        assertEquals(tags.get("destination.name"), "orders");
        assertEquals(tags.get("destination.kind"), "queue");
        assertEquals(tags.get("consumer.group"), "none");
        assertEquals(tags.get("handler.name"), "none");
        assertEquals(tags.get("direction"), "outbound");
        assertEquals(tags.get("event.type"), "message");
        assertEquals(tags.get("event.backfill"), "none");
        assertEquals(tags.get("event.correlation_id"), "order-1");
        assertEquals(tags.get("event.key"), "customer-7");
        assertEquals(tags.get("event.size"), "6");
        assertFalse(tags.containsKey("event.id"));
    }

    @Test
    public void sentTagsHoldWhatTheProviderAssigned() throws JMSException {
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setJMSMessageID("ID:host-1:1:1:1:1");
        message.setJMSTimestamp(1700000000000L);
        assertEquals(ActiveMQObservabilityUtil.sentTags(message),
                Map.of("event.id", "ID:host-1:1:1:1:1", "event.created", "1700000000000"));
    }

    @Test
    public void inboundTagsDescribeTheReceivedMessage() throws JMSException {
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setText("hello");
        message.setJMSMessageID("ID:host-1:1:1:1:1");
        message.setJMSTimestamp(1700000000000L);
        message.setJMSDestination(new ActiveMQTopic("orders.eu"));
        message.setRedeliveryCounter(2);
        Map<String, String> tags = ActiveMQObservabilityUtil.inboundTags(message, "orders.>");
        assertEquals(tags.get("destination.name"), "orders.eu");
        assertEquals(tags.get("direction"), "inbound");
        assertEquals(tags.get("event.id"), "ID:host-1:1:1:1:1");
        assertEquals(tags.get("event.created"), "1700000000000");
        assertEquals(tags.get("event.redelivery_count"), "2");
        assertEquals(tags.get("event.size"), "5");
        assertFalse(tags.containsKey("event.correlation_id"));
        assertFalse(tags.containsKey("event.key"));
    }

    @Test
    public void inboundTagsUseTheConsumersDestinationWithoutOne() throws JMSException {
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        assertEquals(ActiveMQObservabilityUtil.inboundTags(message, "orders").get("destination.name"), "orders");
        assertEquals(ActiveMQObservabilityUtil.inboundTags(message, "orders").get("event.redelivery_count"), "0");
    }

    @Test
    public void bodySizeOfABytesMessageBeingSent() throws JMSException {
        ActiveMQBytesMessage message = new ActiveMQBytesMessage();
        message.writeBytes(new byte[] {1, 2, 3, 4, 5});
        assertEquals(ActiveMQObservabilityUtil.bodySize(message), 5);
        // The body is still sent whole.
        byte[] body = new byte[5];
        assertEquals(message.readBytes(body), 5);
        assertEquals(body, new byte[] {1, 2, 3, 4, 5});
    }

    @Test
    public void bodySizeOfAMapIsItsMarshalledContent() throws JMSException {
        ActiveMQMapMessage message = new ActiveMQMapMessage();
        message.setString("orderId", "42");
        long size = ActiveMQObservabilityUtil.bodySize(message);
        assertEquals(size, message.getContent().getLength());
        assertTrue(size > 0);
        // The map is still sent whole.
        assertEquals(message.getString("orderId"), "42");
        assertEquals(ActiveMQObservabilityUtil.bodySize(new ActiveMQMapMessage()), 0);
    }

    @Test
    public void bodySizeIsUnknownForOtherBodies() throws JMSException {
        assertEquals(ActiveMQObservabilityUtil.bodySize(new ActiveMQObjectMessage()), -1);
    }

    @Test
    public void utf8LengthCountsEncodedBytes() {
        String text = "héllo€😀";
        assertEquals(ActiveMQObservabilityUtil.utf8Length(text), text.getBytes(StandardCharsets.UTF_8).length);
        assertEquals(ActiveMQObservabilityUtil.utf8Length(""), 0);
        assertEquals(ActiveMQObservabilityUtil.utf8Length(null), 0);
    }

    @Test
    public void utf8LengthCountsAnUnmatchedSurrogateAsOneByte() {
        String unmatchedHigh = "a\uD83Db";
        String unmatchedLow = "a\uDE00b";
        assertEquals(ActiveMQObservabilityUtil.utf8Length(unmatchedHigh),
                unmatchedHigh.getBytes(StandardCharsets.UTF_8).length);
        assertEquals(ActiveMQObservabilityUtil.utf8Length(unmatchedLow),
                unmatchedLow.getBytes(StandardCharsets.UTF_8).length);
        assertEquals(ActiveMQObservabilityUtil.utf8Length(unmatchedHigh), 3);
    }

    @Test
    public void traceContextPropertiesAreRecognised() {
        assertTrue(ActiveMQObservabilityUtil.isTraceContextProperty("traceparent"));
        assertTrue(ActiveMQObservabilityUtil.isTraceContextProperty("tracestate"));
        assertTrue(ActiveMQObservabilityUtil.isTraceContextProperty("baggage"));
        assertFalse(ActiveMQObservabilityUtil.isTraceContextProperty("orderId"));
        assertFalse(ActiveMQObservabilityUtil.isTraceContextProperty("Traceparent"));
    }

    @Test
    public void runtimeContextsGetTheLocalHost() {
        Map<String, String> tags = ActiveMQObservabilityUtil.runtimeTags("client", "orders", "app-host-1");
        assertEquals(tags, Map.of("module", "activemq.classic", "protocol", "jms", "type", "client",
                "destination.template", "orders", "host", "app-host-1"));
    }

    @Test
    public void runtimeContextsLeaveOutTheBroker() {
        // A failover to another broker would otherwise split the runtime's request and response time series.
        Map<String, String> tags = ActiveMQObservabilityUtil.runtimeTags("listener", "orders", "app-host-1");
        assertFalse(tags.containsKey("server.address"));
        assertFalse(tags.containsKey("server.port"));
    }

    @Test
    public void serverTagsNameTheBrokerOrNone() {
        assertEquals(ActiveMQObservabilityUtil.serverTags(null),
                Map.of("server.address", "none", "server.port", "none"));
    }

    @Test
    public void runtimeContextsLeaveOutAnUnresolvedHost() {
        Map<String, String> tags = ActiveMQObservabilityUtil.runtimeTags("client", "orders", null);
        assertFalse(tags.containsKey("host"));
        assertEquals(tags.get("destination.template"), "orders");
        assertEquals(tags.get("module"), "activemq.classic");
    }

    @Test
    public void theLocalHostIsNotAStandardTag() {
        assertFalse(ActiveMQObservabilityUtil.standardTags((Connection) null, "client").containsKey("host"));
    }
}
