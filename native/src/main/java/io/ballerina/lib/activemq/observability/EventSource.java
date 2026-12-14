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

import jakarta.jms.Destination;

/**
 * What the events of one producer, consumer or listener service are counted under: the tags of spec 7.6 that don't
 * depend on the event. The broker address is read from the connection when an event is counted, so that a failover
 * counts against the broker in use.
 *
 * @param type                {@code client} or {@code listener}
 * @param destinationTemplate the destination in its low-cardinality form, or {@code none}
 * @param destinationKind     {@code queue}, {@code topic} or {@code none}
 * @param consumerGroup       the durable subscription or virtual topic group, or {@code none}
 * @param handlerName         {@code onMessage} on a listener, {@code none} otherwise
 * @since 0.1.0
 */
public record EventSource(String type, String destinationTemplate, String destinationKind, String consumerGroup,
                          String handlerName) {

    /**
     * The source of a producer's send. A producer has no consumer group, even when it sends to a virtual topic's
     * consumer queue.
     *
     * @param destination the destination, or null when it isn't known
     * @return the source
     */
    public static EventSource producer(Destination destination) {
        EventSource client = client(destination);
        return new EventSource(client.type(), client.destinationTemplate(), client.destinationKind(),
                ActiveMQObservabilityConstants.NONE, ActiveMQObservabilityConstants.NONE);
    }

    /**
     * The source of a pull consumer's receive.
     *
     * @param destination the destination, or null when it isn't known
     * @return the source
     */
    public static EventSource client(Destination destination) {
        if (destination == null) {
            return new EventSource(ActiveMQObservabilityConstants.TYPE_CLIENT, ActiveMQObservabilityConstants.NONE,
                    ActiveMQObservabilityConstants.NONE, ActiveMQObservabilityConstants.NONE,
                    ActiveMQObservabilityConstants.NONE);
        }
        return new EventSource(ActiveMQObservabilityConstants.TYPE_CLIENT,
                ActiveMQObservabilityUtil.destinationTemplate(destination),
                ActiveMQObservabilityUtil.destinationKind(destination),
                ActiveMQObservabilityUtil.consumerGroup(ActiveMQObservabilityUtil.destinationName(destination), null),
                ActiveMQObservabilityConstants.NONE);
    }

    /**
     * The source of a listener service's deliveries.
     *
     * @param destinationName the queue or topic name of the service
     * @param destinationKind {@code queue} or {@code topic}
     * @param subscriberName  the durable subscription's name, or null
     * @param handlerName     the handler the messages go to
     * @return the source
     */
    public static EventSource listener(String destinationName, String destinationKind, String subscriberName,
                                       String handlerName) {
        return new EventSource(ActiveMQObservabilityConstants.TYPE_LISTENER,
                ActiveMQObservabilityUtil.destinationTemplate(destinationName), destinationKind,
                ActiveMQObservabilityUtil.consumerGroup(destinationName, subscriberName), handlerName);
    }

    /**
     * The same source with another handler, such as the service's {@code onError}.
     *
     * @param name the handler's name
     * @return the source
     */
    public EventSource withHandler(String name) {
        return new EventSource(type, destinationTemplate, destinationKind, consumerGroup, name);
    }
}
