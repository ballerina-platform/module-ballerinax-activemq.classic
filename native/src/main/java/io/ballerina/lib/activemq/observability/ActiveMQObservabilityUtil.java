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
import jakarta.jms.Connection;
import jakarta.jms.Destination;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.Queue;
import jakarta.jms.TemporaryQueue;
import jakarta.jms.TemporaryTopic;
import jakarta.jms.Topic;
import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.command.ActiveMQDestination;
import org.apache.activemq.util.JMSExceptionSupport;

import java.io.IOException;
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

    private static final List<String> TRACE_CONTEXT_FIELDS = List.of(ActiveMQObservabilityConstants.TRACEPARENT,
            ActiveMQObservabilityConstants.TRACESTATE);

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
        ServerEndpoint endpoint = serverEndpoint(connection);
        Map<String, String> tags = new HashMap<>();
        tags.put(ActiveMQObservabilityConstants.TAG_MODULE, ActiveMQObservabilityConstants.MODULE_ACTIVEMQ);
        tags.put(ActiveMQObservabilityConstants.TAG_PROTOCOL, ActiveMQObservabilityConstants.PROTOCOL_JMS);
        tags.put(ActiveMQObservabilityConstants.TAG_TYPE, type);
        tags.put(ActiveMQObservabilityConstants.TAG_SERVER_ADDRESS, endpoint.address());
        tags.put(ActiveMQObservabilityConstants.TAG_SERVER_PORT, endpoint.port());
        return tags;
    }

    /**
     * Whether a message property is a trace context field, which the connector owns.
     *
     * @param name the property name
     * @return true for {@code traceparent} and {@code tracestate}
     */
    public static boolean isTraceContextProperty(String name) {
        return TRACE_CONTEXT_FIELDS.contains(name);
    }

    // The trace context a sender wrote into a received message; empty when it carries no traceparent.
    static Map<String, String> traceContextOf(Message message) throws JMSException {
        Map<String, String> traceContext = new HashMap<>();
        if (message.getStringProperty(ActiveMQObservabilityConstants.TRACEPARENT) == null) {
            return traceContext;
        }
        for (String field : TRACE_CONTEXT_FIELDS) {
            String value = message.getStringProperty(field);
            if (value != null) {
                traceContext.put(field, value);
            }
        }
        return traceContext;
    }

    // Replaces the user's trace context properties, if any, so that the message points only at the span that sent it.
    static void writeTraceContext(Message message, Map<String, String> traceContext) throws JMSException {
        if (traceContext.get(ActiveMQObservabilityConstants.TRACEPARENT) == null) {
            return;
        }
        // JMS can only clear all properties, so a stale tracestate is removed through the ActiveMQ message.
        if (message instanceof org.apache.activemq.command.Message activeMQMessage) {
            try {
                for (String field : TRACE_CONTEXT_FIELDS) {
                    activeMQMessage.removeProperty(field);
                }
            } catch (IOException e) {
                throw JMSExceptionSupport.create(e);
            }
        }
        for (String field : TRACE_CONTEXT_FIELDS) {
            String value = traceContext.get(field);
            if (value != null) {
                message.setStringProperty(field, value);
            }
        }
    }
}
