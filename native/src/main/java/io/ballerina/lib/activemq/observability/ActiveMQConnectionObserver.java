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
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.metrics.DefaultMetricRegistry;
import io.ballerina.runtime.observability.metrics.MetricId;
import jakarta.jms.Connection;
import jakarta.jms.MessageConsumer;
import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQMessageConsumer;
import org.apache.activemq.transport.TransportListener;

import java.io.IOException;
import java.lang.ref.WeakReference;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Keeps the gauges of one broker connection: {@code event_links_active} for the connection and for each listener
 * service or pull consumer consuming on it, and {@code event_inprogress{buffered}} for its pull consumers. It also
 * times failover reconnects. The series are counted under the broker the connection was on, so that an interruption
 * lowers the series it raised and a failover to another broker counts against the new one.
 *
 * @since 0.1.0
 */
public final class ActiveMQConnectionObserver implements TransportListener {

    private static final Logger LOGGER = Logger.getLogger(ActiveMQConnectionObserver.class.getName());
    private static final Map<Connection, ActiveMQConnectionObserver> OBSERVERS =
            Collections.synchronizedMap(new WeakHashMap<>());
    // The prefetched messages of the pull consumers counted under each event_inprogress{buffered} series.
    private static final Map<MetricId, Set<ActiveMQMessageConsumer>> BUFFERED = new HashMap<>();

    private final WeakReference<ActiveMQConnection> connection;
    private final EventSource connectionSource;
    // Listener services and pull consumers consuming on the connection, with how many of each.
    private final Map<EventSource, Integer> subscriptions = new HashMap<>();
    private final Map<ActiveMQMessageConsumer, EventSource> bufferedConsumers = new HashMap<>();
    // The broker the gauges are counted under while the connection is up, or null while it is down.
    private ServerEndpoint countedEndpoint = null;
    // Whether a reconnect is being timed, and since when: System.nanoTime() can be negative.
    private boolean reconnecting = false;
    private long interruptedAt = 0;
    private boolean closed = false;

    private ActiveMQConnectionObserver(ActiveMQConnection connection, String type) {
        this.connection = new WeakReference<>(connection);
        this.connectionSource = connectionSource(type);
    }

    // A connection isn't tied to one destination, so its series has none for the destination tags.
    private static EventSource connectionSource(String type) {
        return new EventSource(type, ActiveMQObservabilityConstants.NONE, ActiveMQObservabilityConstants.NONE,
                ActiveMQObservabilityConstants.NONE, ActiveMQObservabilityConstants.NONE);
    }

    /**
     * Shows a new connection's link as down until it starts, so that a connection that never starts, such as one
     * the broker refuses, reports 0 instead of no series. A failover connection that isn't on a broker yet has no
     * series to show.
     *
     * @param connection the connection, created and not started
     * @param type       {@code client} or {@code listener}
     */
    public static void connectionCreated(Connection connection, String type) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        try {
            ServerEndpoint endpoint = ActiveMQObservabilityUtil.serverEndpoint(connection);
            if (!ServerEndpoint.UNKNOWN.equals(endpoint)) {
                ActiveMQMetricsUtil.linksGauge(endpoint, connectionSource(type),
                        ActiveMQObservabilityConstants.LINK_CONNECTION);
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to show an ActiveMQ connection as down", t);
        }
    }

    /**
     * Counts a started connection as an active link.
     *
     * @param connection the started connection
     * @param type       {@code client} or {@code listener}
     */
    public static void connectionStarted(Connection connection, String type) {
        if (!ObserveUtils.isMetricsEnabled() || !(connection instanceof ActiveMQConnection activeMQConnection)) {
            return;
        }
        try {
            ActiveMQConnectionObserver observer = OBSERVERS.computeIfAbsent(connection, c -> {
                ActiveMQConnectionObserver created = new ActiveMQConnectionObserver(activeMQConnection, type);
                activeMQConnection.addTransportListener(created);
                return created;
            });
            observer.up();
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to observe an ActiveMQ connection", t);
        }
    }

    /**
     * Lowers the gauges of a connection that is closed. A connection that is still open, such as one whose shutdown
     * failed before closing it, keeps them.
     *
     * @param connection the connection
     */
    public static void connectionClosed(Connection connection) {
        if (!isClosed(connection)) {
            return;
        }
        ActiveMQConnectionObserver observer = OBSERVERS.remove(connection);
        if (observer != null) {
            observer.close();
        }
    }

    /**
     * Whether a connection is closed. ActiveMQ marks a connection closed even when its close fails.
     *
     * @param connection the connection
     * @return true if it is closed, or isn't an ActiveMQ connection
     */
    public static boolean isClosed(Connection connection) {
        return !(connection instanceof ActiveMQConnection activeMQConnection) || activeMQConnection.isClosed();
    }

    /**
     * Counts a listener service or pull consumer that started consuming on the connection.
     *
     * @param connection the connection
     * @param source     the service or consumer
     */
    public static void subscriptionStarted(Connection connection, EventSource source) {
        ActiveMQConnectionObserver observer = OBSERVERS.get(connection);
        if (observer != null) {
            observer.subscribe(source);
        }
    }

    /**
     * Lowers the count of a listener service or pull consumer that stopped consuming.
     *
     * @param connection the connection
     * @param source     the service or consumer
     */
    public static void subscriptionStopped(Connection connection, EventSource source) {
        ActiveMQConnectionObserver observer = OBSERVERS.get(connection);
        if (observer != null) {
            observer.unsubscribe(source);
        }
    }

    /**
     * Counts a pull consumer's prefetched messages, which the client holds until {@code receive} returns them.
     *
     * @param connection the consumer's connection
     * @param source     the consumer
     * @param consumer   the JMS consumer
     */
    public static void bufferStarted(Connection connection, EventSource source, MessageConsumer consumer) {
        ActiveMQConnectionObserver observer = OBSERVERS.get(connection);
        if (observer != null && consumer instanceof ActiveMQMessageConsumer activeMQConsumer) {
            observer.buffer(activeMQConsumer, source);
        }
    }

    @Override
    public void onCommand(Object command) {
    }

    @Override
    public void onException(IOException error) {
        // The transport has failed for good: a plain connection, or a failover that ran out of attempts.
        down(ActiveMQObservabilityConstants.ERROR_TYPE_OTHER);
    }

    @Override
    public void transportInterupted() {
        synchronized (this) {
            if (!reconnecting) {
                reconnecting = true;
                interruptedAt = System.nanoTime();
            }
        }
        down(null);
    }

    @Override
    public void transportResumed() {
        up();
    }

    private synchronized void up() {
        ActiveMQConnection activeMQConnection = connection.get();
        if (closed || countedEndpoint != null || activeMQConnection == null) {
            return;
        }
        try {
            ServerEndpoint endpoint = ActiveMQObservabilityUtil.serverEndpoint(activeMQConnection);
            if (ServerEndpoint.UNKNOWN.equals(endpoint)) {
                // Not on a broker yet: counted when the transport resumes on one.
                return;
            }
            countedEndpoint = endpoint;
            ActiveMQMetricsUtil.linksGauge(endpoint, connectionSource, ActiveMQObservabilityConstants.LINK_CONNECTION)
                    .increment();
            subscriptions.forEach((source, count) -> ActiveMQMetricsUtil.linksGauge(endpoint, source,
                    ActiveMQObservabilityConstants.LINK_SUBSCRIPTION).increment(count));
            bufferedConsumers.forEach((consumer, source) -> addBuffered(endpoint, source, consumer));
            if (reconnecting) {
                recordReconnect(endpoint, ActiveMQObservabilityConstants.NONE);
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to count an ActiveMQ connection as up", t);
        }
    }

    // A failed reconnect is timed too, with the error type it ended with.
    private synchronized void down(String reconnectErrorType) {
        ServerEndpoint endpoint = countedEndpoint;
        if (endpoint == null) {
            if (reconnectErrorType != null && reconnecting) {
                recordReconnect(ServerEndpoint.UNKNOWN, reconnectErrorType);
            }
            return;
        }
        try {
            countedEndpoint = null;
            ActiveMQMetricsUtil.linksGauge(endpoint, connectionSource, ActiveMQObservabilityConstants.LINK_CONNECTION)
                    .decrement();
            subscriptions.forEach((source, count) -> ActiveMQMetricsUtil.linksGauge(endpoint, source,
                    ActiveMQObservabilityConstants.LINK_SUBSCRIPTION).decrement(count));
            bufferedConsumers.forEach((consumer, source) -> removeBuffered(endpoint, source, consumer));
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to count an ActiveMQ connection as down", t);
        }
    }

    private void recordReconnect(ServerEndpoint endpoint, String errorType) {
        double seconds = (System.nanoTime() - interruptedAt) / 1e9;
        reconnecting = false;
        ActiveMQMetricsUtil.recordReconnect(endpoint, connectionSource, seconds, errorType);
    }

    private synchronized void close() {
        down(null);
        closed = true;
        subscriptions.clear();
        bufferedConsumers.clear();
        ActiveMQConnection activeMQConnection = connection.get();
        if (activeMQConnection != null) {
            activeMQConnection.removeTransportListener(this);
        }
    }

    private synchronized void subscribe(EventSource source) {
        subscriptions.merge(source, 1, Integer::sum);
        if (countedEndpoint != null) {
            ActiveMQMetricsUtil.linksGauge(countedEndpoint, source, ActiveMQObservabilityConstants.LINK_SUBSCRIPTION)
                    .increment();
        }
    }

    private synchronized void unsubscribe(EventSource source) {
        Integer count = subscriptions.get(source);
        if (count == null) {
            return;
        }
        if (count > 1) {
            subscriptions.put(source, count - 1);
        } else {
            subscriptions.remove(source);
        }
        if (countedEndpoint != null) {
            ActiveMQMetricsUtil.linksGauge(countedEndpoint, source, ActiveMQObservabilityConstants.LINK_SUBSCRIPTION)
                    .decrement();
        }
    }

    private synchronized void buffer(ActiveMQMessageConsumer consumer, EventSource source) {
        if (bufferedConsumers.putIfAbsent(consumer, source) == null && countedEndpoint != null) {
            addBuffered(countedEndpoint, source, consumer);
        }
    }

    private static void addBuffered(ServerEndpoint endpoint, EventSource source, ActiveMQMessageConsumer consumer) {
        MetricId id = ActiveMQMetricsUtil.bufferedId(endpoint, source);
        synchronized (BUFFERED) {
            BUFFERED.computeIfAbsent(id, key -> {
                Set<ActiveMQMessageConsumer> consumers = Collections.newSetFromMap(new WeakHashMap<>());
                DefaultMetricRegistry.getInstance().polledGauge(key, consumers,
                        ActiveMQConnectionObserver::prefetched);
                return consumers;
            }).add(consumer);
        }
    }

    private static void removeBuffered(ServerEndpoint endpoint, EventSource source,
                                       ActiveMQMessageConsumer consumer) {
        synchronized (BUFFERED) {
            Set<ActiveMQMessageConsumer> consumers = BUFFERED.get(ActiveMQMetricsUtil.bufferedId(endpoint, source));
            if (consumers != null) {
                consumers.remove(consumer);
            }
        }
    }

    // Read by the metrics reporter when it polls the gauge.
    private static double prefetched(Set<ActiveMQMessageConsumer> consumers) {
        synchronized (BUFFERED) {
            return consumers.stream().mapToInt(ActiveMQMessageConsumer::getMessageSize).sum();
        }
    }
}
