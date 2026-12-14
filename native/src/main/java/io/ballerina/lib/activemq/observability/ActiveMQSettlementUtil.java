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
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.metrics.Gauge;
import io.ballerina.runtime.observability.tracer.BSpan;
import jakarta.jms.Connection;
import jakarta.jms.Destination;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import org.apache.activemq.ActiveMQConnection;
import org.apache.activemq.ActiveMQMessageConsumer;
import org.apache.activemq.ActiveMQSession;
import org.apache.activemq.RedeliveryPolicy;
import org.apache.activemq.transport.TransportListener;

import java.io.IOException;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;

import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.redeliveryCount;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.traceContextOf;

/**
 * Tracks the messages a session has received but not settled, in client acknowledge and transacted modes, and
 * settles them: on the acknowledge, commit or rollback that settles them, on a transaction block's commit or
 * rollback, or after a delivery fails. What is still unsettled when the session closes or its connection fails is
 * released. Settlements are counted by {@link ActiveMQMetricsUtil} and reported on spans
 * by {@link ActiveMQTracingUtil}.
 *
 * @since 0.1.0
 */
public final class ActiveMQSettlementUtil {

    private static final Logger LOGGER = Logger.getLogger(ActiveMQSettlementUtil.class.getName());

    // Unsettled messages per session. Only client acknowledge and transacted sessions track them: the auto modes
    // settle each message as it is received.
    private static final Map<Session, Deliveries> DELIVERIES = Collections.synchronizedMap(new WeakHashMap<>());
    private static final Set<ActiveMQConnection> LISTENED_CONNECTIONS = Collections.newSetFromMap(
            Collections.synchronizedMap(new WeakHashMap<>()));

    /**
     * How a message was settled, for the span that settled it and the count of settlements.
     *
     * @param eventId the message ID
     * @param outcome {@code accepted}, {@code released} or {@code rejected}
     * @param reason  the outcome reason, or {@code none}
     * @param link    the link to the span that received the message, or null
     */
    public record SettledMessage(String eventId, String outcome, String reason, ActiveMQSpanLink link) {

        public SettledMessage(String eventId, String outcome, String reason) {
            this(eventId, outcome, reason, null);
        }
    }

    /**
     * The messages one settlement settled.
     *
     * @param messages the settled messages, in the order they were received
     * @param complete false when the session dropped a message at the tracking limit since its last settlement: the
     *                 settlement settled that message too, so {@code messages} doesn't count all it settled
     */
    record SettledBatch(List<SettledMessage> messages, boolean complete) {

        static final SettledBatch EMPTY = new SettledBatch(List.of(), true);
    }

    // A message its session hasn't settled yet, with the trace context its settlement links to.
    record UnsettledMessage(String messageId, int redeliveryCounter, String destinationName,
                            Map<String, String> linkContext) {

        UnsettledMessage {
            linkContext = Map.copyOf(linkContext);
        }

        // Linked to the span that sent it until the span that receives it is known.
        static UnsettledMessage of(Message message) throws JMSException {
            Destination destination = message.getJMSDestination();
            return new UnsettledMessage(message.getJMSMessageID(), redeliveryCount(message),
                    destination == null ? ActiveMQObservabilityConstants.NONE
                            : ActiveMQObservabilityUtil.destinationName(destination),
                    ObserveUtils.isTracingEnabled() ? traceContextOf(message) : Map.of());
        }

        UnsettledMessage linkedTo(Map<String, String> context) {
            return new UnsettledMessage(messageId, redeliveryCounter, destinationName, context);
        }

        SettledMessage settled(String outcome, String reason) {
            return new SettledMessage(messageId, outcome, reason, linkContext.isEmpty() ? null
                    : new ActiveMQSpanLink(linkContext, ActiveMQTracingUtil.linkAttributes(messageId,
                    destinationName)));
        }
    }

    private ActiveMQSettlementUtil() {
    }

    /**
     * Records a message that its session must still settle, in client acknowledge and transacted modes.
     *
     * @param session  the session that received the message
     * @param consumer the consumer that received it, whose redelivery policy decides when it is dead-lettered
     * @param source   what the message's settlement is counted under
     * @param message  the received message
     */
    public static void trackDelivery(Session session, MessageConsumer consumer, EventSource source,
                                     Message message) {
        // Spans report the settlements and metrics count them.
        if (!ObserveUtils.isObservabilityEnabled()) {
            return;
        }
        try {
            forgetOnTransportFailure(session);
            track(session, maxRedeliveries(consumer), source, UnsettledMessage.of(message));
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to track an ActiveMQ delivery", t);
        }
    }

    static void track(Session session, int maxRedeliveries, EventSource source, UnsettledMessage message) {
        Deliveries deliveries;
        synchronized (DELIVERIES) {
            // A message a closed session received isn't tracked: the session's close released what it had.
            if (session instanceof ActiveMQSession activeMQSession && activeMQSession.isClosed()) {
                return;
            }
            deliveries = DELIVERIES.computeIfAbsent(session, s -> Deliveries.of(maxRedeliveries, source,
                    ActiveMQObservabilityUtil.serverEndpoint(connectionOf(session))));
        }
        deliveries.track(message);
    }

    // The settlement links to the span that received the message: a pull receive or a listener's handler.
    static void trackHandler(Session session, String messageId, BSpan handlerSpan) {
        Deliveries deliveries = DELIVERIES.get(session);
        if (deliveries != null) {
            deliveries.link(messageId, handlerSpan.extractContextAsHttpHeaders());
        }
    }

    /**
     * Settles the session's messages on an acknowledge. A JMS acknowledge settles every message the session has
     * received, in client acknowledge mode only: in a transacted session it does nothing, and the commit or rollback
     * settles them.
     *
     * A failed acknowledge releases the messages only when the connection is closed or its transport has failed, so
     * that the broker hands them back. Otherwise, as when the broker rejects a synchronous acknowledge, the session
     * still holds them: they stay tracked, and whatever ends them later (a retried acknowledge, a recover, the close
     * or a transport failure) settles them. The failed call itself shows on its span.
     *
     * @param environment the environment of the acknowledge
     * @param session     the session that received the acknowledged message, or null if unknown
     * @param failed      whether the acknowledge failed
     */
    public static void settleAcknowledge(Environment environment, Session session, boolean failed) {
        settleAcknowledge(environment, session, failed, failed && isHandedBack(session));
    }

    // handedBack: whether the messages of a failed acknowledge went back to the broker.
    static void settleAcknowledge(Environment environment, Session session, boolean failed, boolean handedBack) {
        if (!isClientAcknowledge(session) || (failed && !handedBack)) {
            return;
        }
        settle(environment, session, (unsettled, maxRedeliveries) ->
                settledAs(unsettled, failed, ActiveMQObservabilityConstants.REASON_ACK_FAILED));
    }

    /**
     * Settles the session's messages on a commit.
     *
     * @param environment the environment of the commit
     * @param session     the committed session
     * @param failed      whether the commit failed, which releases the messages for redelivery
     */
    public static void settleCommit(Environment environment, Session session, boolean failed) {
        settle(environment, session, (unsettled, maxRedeliveries) ->
                settledAs(unsettled, failed, ActiveMQObservabilityConstants.REASON_COMMIT_FAILED));
    }

    /**
     * Settles the session's messages on a rollback: released, or rejected (the broker dead-letters them) once the
     * redelivery policy's limit is used.
     *
     * @param environment the environment of the rollback
     * @param session     the rolled back session
     */
    public static void settleRollback(Environment environment, Session session) {
        settle(environment, session, (unsettled, maxRedeliveries) ->
                rolledBack(unsettled, maxRedeliveries, null, ActiveMQObservabilityConstants.NONE));
    }

    /**
     * Settles the session's messages after a rollback or recover that no call of its own makes, such as the one
     * after onMessage fails. A message the session doesn't track, as in the auto modes, can be given as the one
     * that failed.
     *
     * @param session       the rolled back session
     * @param consumer      the session's consumer
     * @param source        what the settlement is counted under
     * @param failedMessage the message whose failure caused the rollback, or null
     * @param failedReason  the outcome reason of that message if it is released
     * @return the settled messages, in the order they were received; empty when observability is off
     */
    public static List<SettledMessage> settleRolledBack(Session session, MessageConsumer consumer, EventSource source,
                                                        Message failedMessage, String failedReason) {
        if (!ObserveUtils.isObservabilityEnabled()) {
            return List.of();
        }
        try {
            Deliveries deliveries = DELIVERIES.get(session);
            List<SettledMessage> settled = deliveries == null
                    ? rolledBack(List.of(), maxRedeliveries(consumer), failedMessage, failedReason)
                    : rolledBack(deliveries.settleAll(), deliveries.maxRedeliveries(), failedMessage, failedReason);
            ActiveMQMetricsUtil.recordSettled(connectionOf(session), source, settled);
            return settled;
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to settle a rolled back ActiveMQ session", t);
            return List.of();
        }
    }

    /**
     * Releases a closed session's unsettled messages: the broker delivers them again.
     *
     * @param session the closed session
     * @return the released messages, in the order they were received
     */
    public static List<SettledMessage> releaseUnsettled(Session session) {
        return release(DELIVERIES.remove(session));
    }

    /**
     * Settles what a session hands back with a rollback that no call or delivery of its own makes, such as the one
     * after a delivery failed while a transaction block was using the session. It is an ordinary JMS rollback, so
     * the messages are released, or rejected (the broker dead-letters them) once the redelivery policy's limit is
     * used.
     *
     * @param session the session about to be rolled back
     * @return the settled messages, in the order they were received
     */
    public static List<SettledMessage> settleSessionRollback(Session session) {
        try {
            Deliveries deliveries = DELIVERIES.get(session);
            if (deliveries == null) {
                return List.of();
            }
            List<SettledMessage> settled = rolledBack(deliveries.settleAll(), deliveries.maxRedeliveries(), null,
                    ActiveMQObservabilityConstants.NONE);
            ActiveMQMetricsUtil.recordSettled(deliveries.endpoint(), deliveries.source(), settled);
            return settled;
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to settle a rolled back ActiveMQ session", t);
            return List.of();
        }
    }

    // Counted under the broker the messages were tracked on: after a transport failure the connection may report
    // none.
    // Also runs on ActiveMQ's transport thread, after a transport failure, so it never throws.
    private static List<SettledMessage> release(Deliveries deliveries) {
        if (deliveries == null) {
            return List.of();
        }
        try {
            List<SettledMessage> released = settledAs(deliveries.close(), true, ActiveMQObservabilityConstants.NONE);
            ActiveMQMetricsUtil.recordSettled(deliveries.endpoint(), deliveries.source(), released);
            return released;
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to release an ActiveMQ session's unsettled messages", t);
            return List.of();
        }
    }

    // The messages a transaction block's commit or rollback settled for one session.
    static SettledBatch settleBlock(Session session, ActiveMQTransactionTrace.Outcome outcome) throws JMSException {
        Deliveries deliveries = DELIVERIES.get(session);
        if (deliveries == null || outcome == ActiveMQTransactionTrace.Outcome.ROLLBACK_FAILED) {
            // A failed rollback hasn't handed the messages back: the session's close releases them.
            return SettledBatch.EMPTY;
        }
        Deliveries.Taken taken = deliveries.takeAll();
        List<SettledMessage> settled = settledByBlock(taken.messages(), deliveries.maxRedeliveries(), outcome);
        ActiveMQMetricsUtil.recordSettled(connectionOf(session), deliveries.source(), settled);
        return new SettledBatch(settled, taken.complete());
    }

    // A closed session has already released what it tracked.
    private static boolean isClientAcknowledge(Session session) {
        try {
            return session != null && session.getAcknowledgeMode() == Session.CLIENT_ACKNOWLEDGE;
        } catch (JMSException e) {
            return false;
        }
    }

    // Whether a session's unacknowledged messages have gone back to the broker: its connection is closing or closed, or
    // its transport has failed. A session that isn't ActiveMQ's can't tell, so it's taken to have handed them back.
    static boolean isHandedBack(Session session) {
        if (!(connectionOf(session) instanceof ActiveMQConnection connection)) {
            return true;
        }
        return connection.isClosing() || connection.isClosed() || connection.isTransportFailed();
    }

    // The connection a session belongs to, or null for a session that isn't ActiveMQ's.
    static Connection connectionOf(Session session) {
        return session instanceof ActiveMQSession activeMQSession ? activeMQSession.getConnection() : null;
    }

    static List<SettledMessage> settledByBlock(List<UnsettledMessage> unsettled, int maxRedeliveries,
                                               ActiveMQTransactionTrace.Outcome outcome) throws JMSException {
        return switch (outcome) {
            case COMMITTED -> settledAs(unsettled, false, ActiveMQObservabilityConstants.NONE);
            case COMMIT_FAILED -> settledAs(unsettled, true, ActiveMQObservabilityConstants.REASON_COMMIT_FAILED);
            case ROLLED_BACK -> rolledBack(unsettled, maxRedeliveries, null, ActiveMQObservabilityConstants.NONE);
            case ROLLBACK_FAILED -> List.of();
        };
    }

    private static List<SettledMessage> settledAs(List<UnsettledMessage> unsettled, boolean failed,
                                                  String failureReason) {
        String outcome = failed ? ActiveMQObservabilityConstants.OUTCOME_RELEASED
                : ActiveMQObservabilityConstants.OUTCOME_ACCEPTED;
        String reason = failed ? failureReason : ActiveMQObservabilityConstants.NONE;
        return unsettled.stream().map(message -> message.settled(outcome, reason)).toList();
    }

    // All the messages a rollback hands back share its outcome, which the most recent one decides.
    private static List<SettledMessage> rolledBack(List<UnsettledMessage> unsettled, int maxRedeliveries,
                                                   Message failedMessage, String failedReason) throws JMSException {
        List<UnsettledMessage> messages = new ArrayList<>(unsettled);
        String failedId = null;
        if (failedMessage != null) {
            UnsettledMessage failed = UnsettledMessage.of(failedMessage);
            failedId = failed.messageId();
            if (messages.stream().noneMatch(message -> Objects.equals(message.messageId(), failed.messageId()))) {
                messages.add(failed);
            }
        }
        if (messages.isEmpty()) {
            return List.of();
        }
        String outcome = rollbackOutcome(messages.get(messages.size() - 1).redeliveryCounter(), maxRedeliveries);
        boolean exhausted = ActiveMQObservabilityConstants.OUTCOME_REJECTED.equals(outcome);
        List<SettledMessage> settled = new ArrayList<>(messages.size());
        for (UnsettledMessage message : messages) {
            String reason = exhausted ? ActiveMQObservabilityConstants.REASON_REDELIVERY_EXHAUSTED
                    : Objects.equals(message.messageId(), failedId) ? failedReason
                    : ActiveMQObservabilityConstants.NONE;
            settled.add(message.settled(outcome, reason));
        }
        return settled;
    }

    // On a rollback ActiveMQ counts one more redelivery of each message, and dead-letters them all when the most
    // recent one has gone past maximumRedeliveries. -1 means no limit.
    static String rollbackOutcome(int latestRedeliveryCounter, int maxRedeliveries) {
        boolean exhausted = maxRedeliveries != RedeliveryPolicy.NO_MAXIMUM_REDELIVERIES
                && latestRedeliveryCounter >= maxRedeliveries;
        return exhausted ? ActiveMQObservabilityConstants.OUTCOME_REJECTED
                : ActiveMQObservabilityConstants.OUTCOME_RELEASED;
    }

    private static void settle(Environment environment, Session session, Settlement settlement) {
        try {
            Deliveries deliveries = DELIVERIES.get(session);
            if (deliveries == null) {
                // The session tracks nothing: it is in an auto mode, or observability is off.
                return;
            }
            Deliveries.Taken taken = deliveries.takeAll();
            List<SettledMessage> settled = settlement.settle(taken.messages(), deliveries.maxRedeliveries());
            ActiveMQMetricsUtil.recordSettled(connectionOf(session), deliveries.source(), settled);
            ActiveMQTracingUtil.traceSettled(environment, new SettledBatch(settled, taken.complete()));
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to settle ActiveMQ messages", t);
        }
    }

    // How a call settles the messages it took from its session, in the order they were received.
    @FunctionalInterface
    private interface Settlement {
        List<SettledMessage> settle(List<UnsettledMessage> unsettled, int maxRedeliveries) throws JMSException;
    }

    // ActiveMQ hands back what a session had in progress when its transport fails (a failover reconnect included),
    // and the broker redelivers it, so the connection's sessions release what they tracked.
    private static void forgetOnTransportFailure(Session session) {
        if (session instanceof ActiveMQSession activeMQSession) {
            ActiveMQConnection connection = activeMQSession.getConnection();
            if (LISTENED_CONNECTIONS.add(connection)) {
                connection.addTransportListener(new TransportFailureListener(connection));
            }
        }
    }

    private static void releaseSessionsOf(ActiveMQConnection connection) {
        List<Deliveries> released = new ArrayList<>();
        synchronized (DELIVERIES) {
            DELIVERIES.entrySet().removeIf(entry -> {
                boolean onConnection = entry.getKey() instanceof ActiveMQSession activeMQSession
                        && activeMQSession.getConnection() == connection;
                if (onConnection) {
                    released.add(entry.getValue());
                }
                return onConnection;
            });
        }
        released.forEach(ActiveMQSettlementUtil::release);
    }

    private static int maxRedeliveries(MessageConsumer consumer) {
        return consumer instanceof ActiveMQMessageConsumer activeMQConsumer
                ? activeMQConsumer.getRedeliveryPolicy().getMaximumRedeliveries()
                : RedeliveryPolicy.NO_MAXIMUM_REDELIVERIES;
    }

    private static final class TransportFailureListener implements TransportListener {

        private final WeakReference<ActiveMQConnection> connection;

        TransportFailureListener(ActiveMQConnection connection) {
            this.connection = new WeakReference<>(connection);
        }

        @Override
        public void onCommand(Object command) {
        }

        @Override
        public void onException(IOException error) {
            release();
        }

        @Override
        public void transportInterupted() {
            release();
        }

        @Override
        public void transportResumed() {
        }

        private void release() {
            ActiveMQConnection failed = connection.get();
            if (failed != null) {
                releaseSessionsOf(failed);
            }
        }
    }

    /**
     * The unsettled messages of one session, by message ID in the order they arrived. A JMS acknowledge, commit or
     * rollback settles all of them, so only the whole list is taken. It is bounded, dropping the oldest, so that a
     * session that never settles can't grow it without limit. A dropped message leaves the in-flight gauge and isn't
     * counted when it settles, and the settlement that settles it isn't complete. Once closed, it tracks nothing more.
     */
    static final class Deliveries {

        /**
         * The messages a settlement took.
         *
         * @param messages the messages, in the order they were received
         * @param complete false when a message was dropped since the last settlement
         */
        record Taken(List<UnsettledMessage> messages, boolean complete) {
        }

        private final Map<String, UnsettledMessage> messages = new LinkedHashMap<>();
        private final int maxRedeliveries;
        private final EventSource source;
        // The broker the messages are counted under, and its event_inprogress{inflight} series, which always holds
        // the number of messages tracked here; null without metrics.
        private final ServerEndpoint endpoint;
        private final Gauge inflight;
        // Whether a message was dropped at the tracking limit since the last settlement.
        private boolean dropped = false;
        private boolean closed = false;

        Deliveries(int maxRedeliveries, EventSource source, ServerEndpoint endpoint, Gauge inflight) {
            this.maxRedeliveries = maxRedeliveries;
            this.source = source;
            this.endpoint = endpoint;
            this.inflight = inflight;
        }

        static Deliveries of(int maxRedeliveries, EventSource source, ServerEndpoint endpoint) {
            return new Deliveries(maxRedeliveries, source, endpoint,
                    ActiveMQMetricsUtil.inflightGauge(endpoint, source));
        }

        synchronized void track(UnsettledMessage message) {
            if (closed) {
                return;
            }
            // A message tracked again is the newest, which a rollback's outcome depends on.
            boolean tracked = messages.remove(message.messageId()) != null;
            messages.put(message.messageId(), message);
            int added = tracked ? 0 : 1;
            Iterator<String> oldest = messages.keySet().iterator();
            while (messages.size() > ActiveMQObservabilityConstants.MAX_TRACKED_DELIVERIES) {
                oldest.next();
                oldest.remove();
                added--;
                dropped = true;
            }
            adjustInflight(added);
        }

        // Links a tracked message's settlement to another span, keeping its place in the order.
        synchronized void link(String messageId, Map<String, String> linkContext) {
            messages.computeIfPresent(messageId, (id, message) -> message.linkedTo(linkContext));
        }

        // Every settlement of the session settles the messages dropped before it, so it clears the flag.
        synchronized List<UnsettledMessage> settleAll() {
            List<UnsettledMessage> settled = new ArrayList<>(messages.values());
            messages.clear();
            dropped = false;
            adjustInflight(-settled.size());
            return settled;
        }

        // Settles everything, and says whether that is every message the settlement covers.
        synchronized Taken takeAll() {
            boolean complete = !dropped;
            return new Taken(settleAll(), complete);
        }

        // Settles everything and stops tracking, so that a message tracked while its session closes isn't left in
        // flight.
        synchronized List<UnsettledMessage> close() {
            closed = true;
            return settleAll();
        }

        private void adjustInflight(int delta) {
            if (inflight == null || delta == 0) {
                return;
            }
            if (delta > 0) {
                inflight.increment(delta);
            } else {
                inflight.decrement(-delta);
            }
        }

        int maxRedeliveries() {
            return maxRedeliveries;
        }

        EventSource source() {
            return source;
        }

        ServerEndpoint endpoint() {
            return endpoint;
        }

        synchronized int size() {
            return messages.size();
        }
    }
}
