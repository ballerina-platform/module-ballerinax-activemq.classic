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

import io.ballerina.runtime.api.Module;
import io.ballerina.runtime.api.types.Type;
import io.ballerina.runtime.api.utils.TypeUtils;
import io.ballerina.runtime.api.values.BError;
import jakarta.jms.BytesMessage;
import jakarta.jms.Connection;
import jakarta.jms.Destination;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.Queue;
import jakarta.jms.TemporaryQueue;
import jakarta.jms.TemporaryTopic;
import jakarta.jms.TextMessage;
import jakarta.jms.Topic;
import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.command.ActiveMQMapMessage;
import org.apache.activemq.util.ByteSequence;

import java.net.InetAddress;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Util class for Observability-related tasks for ActiveMQ: the tag values the standard defines, derived from JMS
 * connections, destinations and errors.
 *
 * @since 0.1.0
 */
public final class ActiveMQObservabilityUtil {

    // The W3C fields the runtime's propagator gives: the span, vendor state, and the application's baggage.
    private static final List<String> TRACE_CONTEXT_FIELDS = List.of(ActiveMQObservabilityConstants.TRACEPARENT,
            ActiveMQObservabilityConstants.TRACESTATE, ActiveMQObservabilityConstants.BAGGAGE);

    /**
     * The broker endpoint a connection talks to.
     *
     * @param address host or IP address, or {@code none} when unknown
     * @param port    port, or {@code none} when unknown
     */
    record ServerEndpoint(String address, String port) {
        static final ServerEndpoint UNKNOWN = new ServerEndpoint(ActiveMQObservabilityConstants.NONE,
                ActiveMQObservabilityConstants.NONE);
    }

    private ActiveMQObservabilityUtil() {
    }

    // The broker currently in use. A failover transport reports the broker it is connected to, or none while it
    // is reconnecting.
    static ServerEndpoint serverEndpoint(Connection connection) {
        if (!(connection instanceof ActiveMQConnection activeMQConnection)) {
            return ServerEndpoint.UNKNOWN;
        }
        try {
            return parseRemoteAddress(activeMQConnection.getTransport().getRemoteAddress());
        } catch (RuntimeException e) {
            return ServerEndpoint.UNKNOWN;
        }
    }

    // The TCP and SSL transports report "tcp://" + the IP address + ":" + the port, with an IPv6 address unbracketed
    // (tcp://0:0:0:0:0:0:0:1:61616), so the port is after the last colon. The IP address is used, so that each broker
    // has one form.
    static ServerEndpoint parseRemoteAddress(String remoteAddress) {
        if (remoteAddress == null || remoteAddress.isBlank()) {
            return ServerEndpoint.UNKNOWN;
        }
        String address = remoteAddress.trim();
        int schemeEnd = address.indexOf("://");
        if (schemeEnd >= 0) {
            address = address.substring(schemeEnd + 3);
        }
        String host = address;
        String port = ActiveMQObservabilityConstants.NONE;
        int portStart = address.lastIndexOf(':');
        if (portStart >= 0 && isPort(address.substring(portStart + 1))) {
            host = address.substring(0, portStart);
            port = address.substring(portStart + 1);
        }
        return new ServerEndpoint(host.isEmpty() ? ActiveMQObservabilityConstants.NONE : host, port);
    }

    private static boolean isPort(String value) {
        return !value.isEmpty() && value.chars().allMatch(Character::isDigit);
    }

    static String destinationKind(Destination destination) {
        if (destination instanceof Topic) {
            return ActiveMQObservabilityConstants.DESTINATION_KIND_TOPIC;
        }
        return destination instanceof Queue ? ActiveMQObservabilityConstants.DESTINATION_KIND_QUEUE
                : ActiveMQObservabilityConstants.NONE;
    }

    // The exact name, without destination options such as ?consumer.exclusive=true.
    static String destinationName(Destination destination) {
        try {
            String name;
            if (destination instanceof ActiveMQDestination activeMQDestination) {
                name = activeMQDestination.getPhysicalName();
            } else if (destination instanceof Queue queue) {
                name = queue.getQueueName();
            } else if (destination instanceof Topic topic) {
                name = topic.getTopicName();
            } else {
                return ActiveMQObservabilityConstants.NONE;
            }
            return name == null ? ActiveMQObservabilityConstants.NONE : withoutOptions(name);
        } catch (JMSException e) {
            return ActiveMQObservabilityConstants.NONE;
        }
    }

    static String destinationTemplate(Destination destination) {
        if (destination instanceof TemporaryQueue) {
            return ActiveMQObservabilityConstants.TEMPORARY_QUEUE;
        }
        if (destination instanceof TemporaryTopic) {
            return ActiveMQObservabilityConstants.TEMPORARY_TOPIC;
        }
        return destinationName(destination);
    }

    // A queue or topic name in its low-cardinality form. Wildcard subscriptions keep their pattern.
    static String destinationTemplate(String name) {
        return name == null || name.isEmpty() ? ActiveMQObservabilityConstants.NONE : withoutOptions(name);
    }

    private static String withoutOptions(String name) {
        int optionsStart = name.indexOf('?');
        return optionsStart >= 0 ? name.substring(0, optionsStart) : name;
    }

    // The durable subscription's name, or the group of a virtual topic consumer queue
    // (A in Consumer.A.VirtualTopic.orders).
    static String consumerGroup(String destinationName, String subscriberName) {
        if (subscriberName != null && !subscriberName.isEmpty()) {
            return subscriberName;
        }
        if (destinationName == null
                || !destinationName.startsWith(ActiveMQObservabilityConstants.VIRTUAL_TOPIC_CONSUMER_PREFIX)) {
            return ActiveMQObservabilityConstants.NONE;
        }
        String rest = destinationName.substring(ActiveMQObservabilityConstants.VIRTUAL_TOPIC_CONSUMER_PREFIX.length());
        int groupEnd = rest.indexOf('.');
        if (groupEnd <= 0 || !rest.startsWith(ActiveMQObservabilityConstants.VIRTUAL_TOPIC_PREFIX, groupEnd + 1)) {
            return ActiveMQObservabilityConstants.NONE;
        }
        return rest.substring(0, groupEnd);
    }

    // The connector's own errors are classic:Error. Any other failure can't be named, so it is _OTHER.
    static String errorType(BError error) {
        if (error == null) {
            return ActiveMQObservabilityConstants.NONE;
        }
        Type type = TypeUtils.getType(error);
        Module module = type == null ? null : type.getPackage();
        if (module != null && ActiveMQObservabilityConstants.MODULE_ORG.equals(module.getOrg())
                && ActiveMQObservabilityConstants.MODULE_ACTIVEMQ.equals(module.getName())
                && type.getName() != null && !type.getName().isEmpty()) {
            return type.getName();
        }
        return ActiveMQObservabilityConstants.ERROR_TYPE_OTHER;
    }

    // The low-cardinality tags that go on both spans and the runtime's metrics.
    static Map<String, String> standardTags(Connection connection, String type) {
        return standardTags(serverEndpoint(connection), type);
    }

    // With the broker given, for a gauge that must be lowered on the series it was raised on.
    static Map<String, String> standardTags(ServerEndpoint endpoint, String type) {
        Map<String, String> tags = new HashMap<>();
        tags.put(ActiveMQObservabilityConstants.TAG_MODULE, ActiveMQObservabilityConstants.MODULE_ACTIVEMQ);
        tags.put(ActiveMQObservabilityConstants.TAG_PROTOCOL, ActiveMQObservabilityConstants.PROTOCOL_JMS);
        tags.put(ActiveMQObservabilityConstants.TAG_TYPE, type);
        tags.put(ActiveMQObservabilityConstants.TAG_SERVER_ADDRESS, endpoint.address());
        tags.put(ActiveMQObservabilityConstants.TAG_SERVER_PORT, endpoint.port());
        return tags;
    }

    // The tags of the runtime's context of a handler or client call, which also label the runtime's requests_total
    // and response_time_* metrics: the connector, the type, the destination and the local host. The host goes on
    // these contexts only, never on the event_* metrics. The broker isn't among them, because a failover to another
    // broker would split those series: it goes on the span instead (serverTags).
    static Map<String, String> runtimeTags(String type, String destinationTemplate) {
        return runtimeTags(type, destinationTemplate, LocalHost.NAME);
    }

    // The host is left out when it can't be resolved (null).
    static Map<String, String> runtimeTags(String type, String destinationTemplate, String host) {
        Map<String, String> tags = new HashMap<>();
        tags.put(ActiveMQObservabilityConstants.TAG_MODULE, ActiveMQObservabilityConstants.MODULE_ACTIVEMQ);
        tags.put(ActiveMQObservabilityConstants.TAG_PROTOCOL, ActiveMQObservabilityConstants.PROTOCOL_JMS);
        tags.put(ActiveMQObservabilityConstants.TAG_TYPE, type);
        tags.put(ActiveMQObservabilityConstants.TAG_DESTINATION_TEMPLATE, destinationTemplate);
        if (host != null) {
            tags.put(ActiveMQObservabilityConstants.TAG_HOST, host);
        }
        return tags;
    }

    // The broker a call or handler talks to, for its span only.
    static Map<String, String> serverTags(Connection connection) {
        ServerEndpoint endpoint = serverEndpoint(connection);
        Map<String, String> tags = new HashMap<>();
        tags.put(ActiveMQObservabilityConstants.TAG_SERVER_ADDRESS, endpoint.address());
        tags.put(ActiveMQObservabilityConstants.TAG_SERVER_PORT, endpoint.port());
        return tags;
    }

    // The local hostname, resolved once, on first use; null when it can't be resolved.
    private static final class LocalHost {
        static final String NAME = resolve();

        private static String resolve() {
            try {
                return InetAddress.getLocalHost().getHostName();
            } catch (Exception e) {
                return null;
            }
        }
    }

    // The span tags of a message being sent. The provider assigns the ID and timestamp during the send.
    static Map<String, String> outboundTags(Destination destination, Message message) throws JMSException {
        Map<String, String> tags = messageTags(message, ActiveMQObservabilityConstants.DIRECTION_OUTBOUND);
        tags.put(ActiveMQObservabilityConstants.TAG_DESTINATION_NAME, destinationName(destination));
        tags.put(ActiveMQObservabilityConstants.TAG_DESTINATION_KIND, destinationKind(destination));
        tags.put(ActiveMQObservabilityConstants.TAG_CONSUMER_GROUP, ActiveMQObservabilityConstants.NONE);
        tags.put(ActiveMQObservabilityConstants.TAG_HANDLER_NAME, ActiveMQObservabilityConstants.NONE);
        return tags;
    }

    // The span tags a message gets once the provider has sent it.
    static Map<String, String> sentTags(Message message) throws JMSException {
        Map<String, String> tags = new HashMap<>();
        putIfPresent(tags, ActiveMQObservabilityConstants.TAG_EVENT_ID, message.getJMSMessageID());
        putCreated(tags, message);
        return tags;
    }

    // The span tags of a received message. Its destination is the exact one, which a wildcard subscription
    // doesn't name; without one, the consumer's is used.
    static Map<String, String> inboundTags(Message message, String consumerDestinationName) throws JMSException {
        Map<String, String> tags = messageTags(message, ActiveMQObservabilityConstants.DIRECTION_INBOUND);
        Destination destination = message.getJMSDestination();
        tags.put(ActiveMQObservabilityConstants.TAG_DESTINATION_NAME, destination != null
                ? destinationName(destination) : destinationTemplate(consumerDestinationName));
        tags.putAll(sentTags(message));
        tags.put(ActiveMQObservabilityConstants.TAG_EVENT_REDELIVERY_COUNT, String.valueOf(redeliveryCount(message)));
        return tags;
    }

    // JMS providers must set JMSXDeliveryCount, and it is 1 on the first delivery.
    static int redeliveryCount(Message message) throws JMSException {
        return message.propertyExists(ActiveMQObservabilityConstants.JMSX_DELIVERY_COUNT)
                ? Math.max(message.getIntProperty(ActiveMQObservabilityConstants.JMSX_DELIVERY_COUNT) - 1, 0) : 0;
    }

    private static Map<String, String> messageTags(Message message, String direction) throws JMSException {
        Map<String, String> tags = new HashMap<>();
        tags.put(ActiveMQObservabilityConstants.TAG_DIRECTION, direction);
        tags.put(ActiveMQObservabilityConstants.TAG_EVENT_TYPE, ActiveMQObservabilityConstants.EVENT_TYPE_MESSAGE);
        tags.put(ActiveMQObservabilityConstants.TAG_EVENT_BACKFILL, ActiveMQObservabilityConstants.NONE);
        putIfPresent(tags, ActiveMQObservabilityConstants.TAG_EVENT_CORRELATION_ID, message.getJMSCorrelationID());
        putIfPresent(tags, ActiveMQObservabilityConstants.TAG_EVENT_KEY,
                message.getStringProperty(ActiveMQObservabilityConstants.JMSX_GROUP_ID));
        long size = bodySize(message);
        if (size >= 0) {
            tags.put(ActiveMQObservabilityConstants.TAG_EVENT_SIZE, String.valueOf(size));
        }
        return tags;
    }

    // The payload body size in bytes: UTF-8 text, the bytes, or a map's marshalled content. -1 for other bodies.
    static long bodySize(Message message) throws JMSException {
        if (message instanceof TextMessage textMessage) {
            return utf8Length(textMessage.getText());
        }
        if (message instanceof BytesMessage bytesMessage) {
            // The body of a message being sent can't be read until it is reset to read-only, which a send allows.
            bytesMessage.reset();
            return bytesMessage.getBodyLength();
        }
        if (message instanceof ActiveMQMapMessage mapMessage) {
            // A map being sent isn't marshalled yet; storeContent does what the send would, and keeps the map.
            mapMessage.storeContent();
            ByteSequence content = mapMessage.getContent();
            return content == null ? 0 : content.getLength();
        }
        return -1;
    }

    // Counted without encoding, since the text can be large.
    static long utf8Length(String text) {
        if (text == null) {
            return 0;
        }
        long length = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c < 0x80) {
                length += 1;
            } else if (c < 0x800) {
                length += 2;
            } else if (Character.isHighSurrogate(c) && i + 1 < text.length()
                    && Character.isLowSurrogate(text.charAt(i + 1))) {
                length += 4;
                i++;
            } else if (Character.isSurrogate(c)) {
                // An unmatched surrogate is encoded as the one-byte replacement '?'.
                length += 1;
            } else {
                length += 3;
            }
        }
        return length;
    }

    private static void putCreated(Map<String, String> tags, Message message) throws JMSException {
        long timestamp = message.getJMSTimestamp();
        if (timestamp > 0) {
            tags.put(ActiveMQObservabilityConstants.TAG_EVENT_CREATED, String.valueOf(timestamp));
        }
    }

    private static void putIfPresent(Map<String, String> tags, String key, String value) {
        if (value != null && !value.isEmpty()) {
            tags.put(key, value);
        }
    }

    /**
     * Whether a message property is a trace context field, which the connector owns.
     *
     * @param name the property name
     * @return true for {@code traceparent}, {@code tracestate} and {@code baggage}
     */
    public static boolean isTraceContextProperty(String name) {
        return TRACE_CONTEXT_FIELDS.contains(name);
    }

    // The trace context a sender wrote into a received message; empty when it carries no traceparent. A field that
    // can't be read as a string, such as a map property, counts as absent, so it can't stop the message from being
    // traced or tracked.
    static Map<String, String> traceContextOf(Message message) {
        Map<String, String> traceContext = new HashMap<>();
        if (traceContextField(message, ActiveMQObservabilityConstants.TRACEPARENT) == null) {
            return traceContext;
        }
        for (String field : TRACE_CONTEXT_FIELDS) {
            String value = traceContextField(message, field);
            if (value != null) {
                traceContext.put(field, value);
            }
        }
        return traceContext;
    }

    private static String traceContextField(Message message, String field) {
        try {
            return message.getStringProperty(field);
        } catch (JMSException e) {
            return null;
        }
    }

    // A trace context the user set on the message wins, as in the other connectors: a message that already carries a
    // traceparent is left as it is. Otherwise each field is written unless the user set it, such as their own baggage.
    // Received messages never pass the sender's trace context on to the application, so this can't forward a stale
    // one.
    static void writeTraceContext(Message message, Map<String, String> traceContext) throws JMSException {
        if (traceContext.get(ActiveMQObservabilityConstants.TRACEPARENT) == null
                || message.propertyExists(ActiveMQObservabilityConstants.TRACEPARENT)) {
            return;
        }
        for (String field : TRACE_CONTEXT_FIELDS) {
            String value = traceContext.get(field);
            if (value != null && !message.propertyExists(field)) {
                message.setStringProperty(field, value);
            }
        }
    }
}
