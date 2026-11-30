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
import io.ballerina.lib.activemq.observability.ActiveMQSettlementUtil.SettledMessage;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.metrics.DefaultMetricRegistry;
import io.ballerina.runtime.observability.metrics.Gauge;
import io.ballerina.runtime.observability.metrics.MetricId;
import io.ballerina.runtime.observability.metrics.StatisticConfig;
import io.ballerina.runtime.observability.metrics.Tag;
import jakarta.jms.Connection;
import jakarta.jms.Destination;
import jakarta.jms.Message;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Counts the events of the Observability Standard for Event Integrations: {@code event_total}, once per event at
 * each stage it finishes, and {@code event_bytes_transferred_total}. Every series of a metric has the same tag keys,
 * with {@code none} where there's no value, so that the same queries work on all of them.
 *
 * @since 0.1.0
 */
public final class ActiveMQMetricsUtil {

    private static final Logger LOGGER = Logger.getLogger(ActiveMQMetricsUtil.class.getName());
    // The windows the runtime's observer uses for response_time_seconds.
    private static final StatisticConfig[] DURATION_STATISTICS = {
            StatisticConfig.builder().expiry(Duration.ofSeconds(10))
                    .percentiles(StatisticConfig.DEFAULT.getPercentiles()).build(),
            StatisticConfig.builder().expiry(Duration.ofMinutes(1))
                    .percentiles(StatisticConfig.DEFAULT.getPercentiles()).build(),
            StatisticConfig.builder().expiry(Duration.ofMinutes(5))
                    .percentiles(StatisticConfig.DEFAULT.getPercentiles()).build()};

    private ActiveMQMetricsUtil() {
    }

    /**
     * Counts a message taken from the broker. In the auto acknowledgement modes, the session settles it as it is
     * received, so it is also counted as accepted.
     *
     * @param connection the connection it arrived on
     * @param source     the consumer or service that took it
     * @param message    the message
     * @param settled    whether the session settles it on receipt
     */
    public static void recordReceived(Connection connection, EventSource source, Message message, boolean settled) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        try {
            countEvent(connection, source, ActiveMQObservabilityConstants.STAGE_RECEIVED,
                    ActiveMQObservabilityConstants.OUTCOME_SUCCESS, ActiveMQObservabilityConstants.NONE,
                    ActiveMQObservabilityConstants.NONE, 1);
            countBytes(connection, source, ActiveMQObservabilityConstants.DIRECTION_INBOUND,
                    ActiveMQObservabilityUtil.bodySize(message));
            if (settled) {
                recordAccepted(connection, source, message);
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to count a received ActiveMQ message", t);
        }
    }

    /**
     * Counts a message the session settled without a call of its own, as in the auto acknowledgement modes.
     *
     * @param connection the connection it arrived on
     * @param source     the consumer or service that took it
     * @param message    the message
     */
    public static void recordAccepted(Connection connection, EventSource source, Message message) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        try {
            recordSettled(connection, source, List.of(new SettledMessage(message.getJMSMessageID(),
                    ActiveMQObservabilityConstants.OUTCOME_ACCEPTED, ActiveMQObservabilityConstants.NONE)));
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to count an accepted ActiveMQ message", t);
        }
    }

    /**
     * Counts a send that isn't part of a transaction block: published, with the error when it failed.
     *
     * @param connection  the producer's connection, or null when it isn't known
     * @param destination the destination, or null when the send failed before it was known
     * @param message     the message, or null when the send failed before it was built
     * @param error       the error the send returns, or null
     */
    public static void recordPublished(Connection connection, Destination destination, Message message,
                                       BError error) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        try {
            EventSource source = EventSource.client(destination);
            long size = error == null && message != null ? ActiveMQObservabilityUtil.bodySize(message) : -1;
            recordPublished(connection, source, 1, size, error);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to count a published ActiveMQ message", t);
        }
    }

    // Counts sends to one destination, published together: one send, or the sends a transaction block commits.
    static void recordPublished(Connection connection, EventSource source, long count, long bytes, BError error) {
        String outcome = error == null ? ActiveMQObservabilityConstants.OUTCOME_SUCCESS
                : ActiveMQObservabilityConstants.OUTCOME_FAILURE;
        countEvent(connection, source, ActiveMQObservabilityConstants.STAGE_PUBLISHED, outcome,
                ActiveMQObservabilityConstants.NONE, ActiveMQObservabilityUtil.errorType(error), count);
        if (error == null) {
            countBytes(connection, source, ActiveMQObservabilityConstants.DIRECTION_OUTBOUND, bytes);
        }
    }

    // Counts each settled message once, with its outcome and reason. A failed acknowledge or commit returns a
    // classic:Error.
    static void recordSettled(Connection connection, EventSource source, List<SettledMessage> settled) {
        if (ObserveUtils.isMetricsEnabled() && !settled.isEmpty()) {
            recordSettled(ActiveMQObservabilityUtil.serverEndpoint(connection), source, settled);
        }
    }

    // Counted under the given broker, for messages released once the connection may no longer report it.
    static void recordSettled(ServerEndpoint endpoint, EventSource source, List<SettledMessage> settled) {
        if (!ObserveUtils.isMetricsEnabled() || settled.isEmpty()) {
            return;
        }
        try {
            for (SettledMessage message : settled) {
                String errorType = ActiveMQObservabilityConstants.REASON_ACK_FAILED.equals(message.reason())
                        || ActiveMQObservabilityConstants.REASON_COMMIT_FAILED.equals(message.reason())
                        ? ActiveMQObservabilityConstants.ERROR_TYPE_ERROR : ActiveMQObservabilityConstants.NONE;
                countEvent(endpoint, source, ActiveMQObservabilityConstants.STAGE_SETTLED, message.outcome(),
                        message.reason(), errorType, 1);
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to count settled ActiveMQ messages", t);
        }
    }

    private static void countEvent(Connection connection, EventSource source, String stage, String outcome,
                                   String reason, String errorType, long count) {
        if (count > 0) {
            countEvent(ActiveMQObservabilityUtil.serverEndpoint(connection), source, stage, outcome, reason,
                    errorType, count);
        }
    }

    private static void countEvent(ServerEndpoint endpoint, EventSource source, String stage, String outcome,
                                   String reason, String errorType, long count) {
        if (count > 0) {
            increment(ActiveMQObservabilityConstants.METRIC_EVENT_TOTAL,
                    ActiveMQObservabilityConstants.METRIC_EVENT_TOTAL_DESCRIPTION,
                    eventTags(endpoint, source, stage, outcome, reason, errorType), count);
        }
    }

    private static void countBytes(Connection connection, EventSource source, String direction, long bytes) {
        if (bytes > 0) {
            increment(ActiveMQObservabilityConstants.METRIC_BYTES_TRANSFERRED,
                    ActiveMQObservabilityConstants.METRIC_BYTES_TRANSFERRED_DESCRIPTION,
                    bytesTransferredTags(connection, source, direction), bytes);
        }
    }

    /**
     * Counts a message the listener has given to its handler, in the auto modes, where the session settles it once
     * the handler ends.
     *
     * @param connection the listener's connection
     * @param source     the service
     * @return the gauge to lower when the handler ends, or null when metrics are off
     */
    public static Gauge handlerStarted(Connection connection, EventSource source) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return null;
        }
        try {
            Gauge inflight = inprogressGauge(ActiveMQObservabilityUtil.serverEndpoint(connection), source,
                    ActiveMQObservabilityConstants.INPROGRESS_INFLIGHT);
            inflight.increment();
            return inflight;
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to count an ActiveMQ message in flight", t);
            return null;
        }
    }

    /**
     * Lowers the in-flight count of a handler that has ended.
     *
     * @param inflight the gauge {@link #handlerStarted} returned, or null
     */
    public static void handlerFinished(Gauge inflight) {
        if (inflight != null) {
            inflight.decrement();
        }
    }

    // The in-flight gauge of a session's unsettled messages, or null when metrics are off.
    static Gauge inflightGauge(ServerEndpoint endpoint, EventSource source) {
        return ObserveUtils.isMetricsEnabled()
                ? inprogressGauge(endpoint, source, ActiveMQObservabilityConstants.INPROGRESS_INFLIGHT) : null;
    }

    // event_inprogress for one kind; shared by every consumer or service with the same tags, as the runtime's own
    // inprogress_requests is, so each raises and lowers it by what it holds.
    static Gauge inprogressGauge(ServerEndpoint endpoint, EventSource source, String kind) {
        Map<String, String> tags = baseTags(endpoint, source);
        tags.put(ActiveMQObservabilityConstants.TAG_INPROGRESS_KIND, kind);
        return gauge(ActiveMQObservabilityConstants.METRIC_INPROGRESS,
                ActiveMQObservabilityConstants.METRIC_INPROGRESS_DESCRIPTION, tags);
    }

    // event_links_active for one kind of link; it counts the links of that kind that are up.
    static Gauge linksGauge(ServerEndpoint endpoint, EventSource source, String kind) {
        Map<String, String> tags = baseTags(endpoint, source);
        tags.put(ActiveMQObservabilityConstants.TAG_LINK_KIND, kind);
        return gauge(ActiveMQObservabilityConstants.METRIC_LINKS_ACTIVE,
                ActiveMQObservabilityConstants.METRIC_LINKS_ACTIVE_DESCRIPTION, tags);
    }

    static MetricId bufferedId(ServerEndpoint endpoint, EventSource source) {
        Map<String, String> tags = baseTags(endpoint, source);
        tags.put(ActiveMQObservabilityConstants.TAG_INPROGRESS_KIND,
                ActiveMQObservabilityConstants.INPROGRESS_BUFFERED);
        return new MetricId(ActiveMQObservabilityConstants.METRIC_INPROGRESS,
                ActiveMQObservabilityConstants.METRIC_INPROGRESS_DESCRIPTION, metricTags(tags));
    }

    /**
     * Times the binding of a received payload to the type the handler asks for, which happens before the handler
     * runs and so isn't part of its response time.
     *
     * @param connection the listener's connection
     * @param source     the service
     * @param nanos      how long the binding took
     * @param failed     whether it failed; the handler then gets a classic:Error through onError
     */
    public static void recordDataBinding(Connection connection, EventSource source, long nanos, boolean failed) {
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        try {
            Map<String, String> tags = baseTags(connection, source);
            tags.put(ActiveMQObservabilityConstants.TAG_HANDLER_NAME, source.handlerName());
            tags.put(ActiveMQObservabilityConstants.TAG_ERROR_TYPE, failed
                    ? ActiveMQObservabilityConstants.ERROR_TYPE_ERROR : ActiveMQObservabilityConstants.NONE);
            DefaultMetricRegistry.getInstance().gauge(new MetricId(
                    ActiveMQObservabilityConstants.METRIC_DATABINDING_DURATION,
                    ActiveMQObservabilityConstants.METRIC_DATABINDING_DURATION_DESCRIPTION, metricTags(tags)),
                    DURATION_STATISTICS).setValue(nanos / 1e9);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to time an ActiveMQ data binding", t);
        }
    }

    // A reconnect, timed like the runtime times calls: response_time_seconds uses the same statistic configs.
    static void recordReconnect(ServerEndpoint endpoint, EventSource source, double seconds, String errorType) {
        Map<String, String> tags = baseTags(endpoint, source);
        tags.put(ActiveMQObservabilityConstants.TAG_OPERATION_TYPE, ActiveMQObservabilityConstants.OPERATION_RECONNECT);
        tags.put(ActiveMQObservabilityConstants.TAG_ERROR_TYPE, errorType);
        DefaultMetricRegistry.getInstance().gauge(new MetricId(ActiveMQObservabilityConstants.METRIC_OPERATION_DURATION,
                ActiveMQObservabilityConstants.METRIC_OPERATION_DURATION_DESCRIPTION, metricTags(tags)),
                DURATION_STATISTICS).setValue(seconds);
    }

    // The base set of spec 7.6, which every event_* metric carries.
    static Map<String, String> baseTags(Connection connection, EventSource source) {
        return baseTags(ActiveMQObservabilityUtil.serverEndpoint(connection), source);
    }

    static Map<String, String> baseTags(ServerEndpoint endpoint, EventSource source) {
        Map<String, String> tags = ActiveMQObservabilityUtil.standardTags(endpoint, source.type());
        tags.put(ActiveMQObservabilityConstants.TAG_DESTINATION_TEMPLATE, source.destinationTemplate());
        tags.put(ActiveMQObservabilityConstants.TAG_DESTINATION_KIND, source.destinationKind());
        tags.put(ActiveMQObservabilityConstants.TAG_CONSUMER_GROUP, source.consumerGroup());
        tags.put(ActiveMQObservabilityConstants.TAG_DESTINATION_PARTITION, ActiveMQObservabilityConstants.NONE);
        return tags;
    }

    static Map<String, String> eventTotalTags(Connection connection, EventSource source, String stage, String outcome,
                                              String reason, String errorType) {
        return eventTags(ActiveMQObservabilityUtil.serverEndpoint(connection), source, stage, outcome, reason,
                errorType);
    }

    private static Map<String, String> eventTags(ServerEndpoint endpoint, EventSource source, String stage,
                                                 String outcome, String reason, String errorType) {
        Map<String, String> tags = baseTags(endpoint, source);
        tags.put(ActiveMQObservabilityConstants.TAG_ERROR_TYPE, errorType);
        tags.put(ActiveMQObservabilityConstants.TAG_EVENT_STAGE, stage);
        tags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME, outcome);
        tags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME_REASON, reason);
        tags.put(ActiveMQObservabilityConstants.TAG_HANDLER_NAME, source.handlerName());
        tags.put(ActiveMQObservabilityConstants.TAG_EVENT_TYPE, ActiveMQObservabilityConstants.EVENT_TYPE_MESSAGE);
        tags.put(ActiveMQObservabilityConstants.TAG_EVENT_BACKFILL, ActiveMQObservabilityConstants.NONE);
        return tags;
    }

    static Map<String, String> bytesTransferredTags(Connection connection, EventSource source, String direction) {
        Map<String, String> tags = baseTags(connection, source);
        tags.put(ActiveMQObservabilityConstants.TAG_DIRECTION, direction);
        return tags;
    }

    private static void increment(String name, String description, Map<String, String> tags, long amount) {
        DefaultMetricRegistry.getInstance().counter(new MetricId(name, description, metricTags(tags)))
                .increment(amount);
    }

    private static Gauge gauge(String name, String description, Map<String, String> tags) {
        return DefaultMetricRegistry.getInstance().gauge(new MetricId(name, description, metricTags(tags)));
    }

    private static Set<Tag> metricTags(Map<String, String> tags) {
        Set<Tag> metricTags = new HashSet<>();
        tags.forEach((key, value) -> metricTags.add(new Tag(key, value)));
        return metricTags;
    }
}
