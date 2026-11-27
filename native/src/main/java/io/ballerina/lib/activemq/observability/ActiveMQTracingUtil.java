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

import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.ObserverContext;
import io.ballerina.runtime.observability.tracer.BSpan;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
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
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;

import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.consumerGroup;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.destinationKind;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.destinationName;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.destinationTemplate;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.errorType;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.inboundTags;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.outboundTags;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.redeliveryCount;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.sentTags;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.standardTags;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.traceContextOf;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.writeTraceContext;

/**
 * Providing tracing functionality to ActiveMQ. The tags added to a call's observer context reach both its span and
 * the runtime's metrics for the call. Trace context travels in the {@code traceparent} and {@code tracestate} JMS
 * string properties.
 *
 * @since 0.1.0
 */
public final class ActiveMQTracingUtil {

    private static final Logger LOGGER = Logger.getLogger(ActiveMQTracingUtil.class.getName());

    // Unsettled messages per session, for the settlement spans. Only client acknowledge and transacted sessions track
    // them: the auto modes settle each message as it is received.
    private static final Map<Session, Deliveries> DELIVERIES = Collections.synchronizedMap(new WeakHashMap<>());
    private static final Set<ActiveMQConnection> LISTENED_CONNECTIONS = Collections.newSetFromMap(
            Collections.synchronizedMap(new WeakHashMap<>()));

    /**
     * How a message was settled, for the span that settled it.
     *
     * @param eventId     the message ID
     * @param outcome     {@code accepted}, {@code released} or {@code dead_lettered}
     * @param reason      the outcome reason, or {@code none}
     * @param link        the link to the span that received the message, or null
     */
    public record SettledMessage(String eventId, String outcome, String reason, ActiveMQSpanLink link) {

        public SettledMessage(String eventId, String outcome, String reason) {
            this(eventId, outcome, reason, null);
        }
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
                    traceContextOf(message));
        }

        UnsettledMessage linkedTo(Map<String, String> context) {
            return new UnsettledMessage(messageId, redeliveryCounter, destinationName, context);
        }

        SettledMessage settled(String outcome, String reason) {
            return new SettledMessage(messageId, outcome, reason, linkContext.isEmpty() ? null
                    : new ActiveMQSpanLink(linkContext, linkAttributes(messageId, destinationName)));
        }
    }

    private ActiveMQTracingUtil() {
    }

    /**
     * Adds the standard tags to the runtime's observation of a producer or pull consumer call.
     *
     * @param environment the environment of the call
     * @param connection  the connection the call uses
     * @param destination the destination of the call, or null when it has none
     */
    public static void traceClientCall(Environment environment, Connection connection, Destination destination) {
        try {
            ObserverContext observerContext = observedContext(environment);
            if (observerContext != null) {
                setCallTags(observerContext, connection, ActiveMQObservabilityConstants.TYPE_CLIENT,
                        destination == null ? ActiveMQObservabilityConstants.NONE : destinationTemplate(destination));
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to tag an ActiveMQ client call", t);
        }
    }

    /**
     * Adds the standard tags to the runtime's observation of a call on a listener's Caller.
     *
     * @param environment     the environment of the call
     * @param connection      the listener's connection
     * @param destinationName the queue or topic name of the service
     */
    public static void traceCallerCall(Environment environment, Connection connection, String destinationName) {
        try {
            ObserverContext observerContext = observedContext(environment);
            if (observerContext != null) {
                setCallTags(observerContext, connection, ActiveMQObservabilityConstants.TYPE_LISTENER,
                        destinationTemplate(destinationName));
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to tag an ActiveMQ Caller call", t);
        }
    }

    /**
     * Writes the trace context of the send's span into the message, replacing any the user set, and adds the
     * message's tags to the span. Called just before the message is sent.
     *
     * @param environment the environment of the send
     * @param destination the destination of the send
     * @param message     the message about to be sent
     */
    public static void traceSend(Environment environment, Destination destination, Message message) {
        try {
            BSpan span = tracedSpan(environment);
            if (span != null) {
                writeTraceContext(message, span.extractContextAsHttpHeaders());
                span.addTags(outboundTags(destination, message));
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to trace an ActiveMQ send", t);
        }
    }

    /**
     * Adds the message ID and timestamp, which the provider assigns during the send, to the span of a send.
     *
     * @param environment the environment of the send
     * @param message     the message that was sent
     */
    public static void traceSent(Environment environment, Message message) {
        try {
            BSpan span = tracedSpan(environment);
            if (span != null) {
                span.addTags(sentTags(message));
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to trace a sent ActiveMQ message", t);
        }
    }

    /**
     * Adds the stage, outcome and error type to the span of a send. A transacted send is only published when the
     * transaction commits, so it has no stage of its own.
     *
     * @param environment the environment of the send
     * @param result      the result of the send: null, or the error it returns
     * @param transacted  whether the producer is transacted
     */
    public static void traceSendOutcome(Environment environment, Object result, boolean transacted) {
        try {
            BSpan span = tracedSpan(environment);
            if (span == null) {
                return;
            }
            BError error = result instanceof BError bError ? bError : null;
            Map<String, String> tags = new HashMap<>();
            if (transacted) {
                tags.put(ActiveMQObservabilityConstants.TAG_EVENT_STAGE, ActiveMQObservabilityConstants.NONE);
                tags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME, ActiveMQObservabilityConstants.NONE);
            } else {
                tags.put(ActiveMQObservabilityConstants.TAG_EVENT_STAGE,
                        ActiveMQObservabilityConstants.STAGE_PUBLISHED);
                tags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME, error == null
                        ? ActiveMQObservabilityConstants.OUTCOME_SUCCESS
                        : ActiveMQObservabilityConstants.OUTCOME_FAILURE);
            }
            tags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME_REASON, ActiveMQObservabilityConstants.NONE);
            tags.put(ActiveMQObservabilityConstants.TAG_ERROR_TYPE, errorType(error));
            span.addTags(tags);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to trace the outcome of an ActiveMQ send", t);
        }
    }

    /**
     * Adds the stage and the message's tags to the span of a pull receive. In the auto acknowledgement modes the
     * message is settled as it is received, so the span also gets its {@code settled} event.
     *
     * @param environment     the environment of the receive
     * @param session         the consumer's session
     * @param destination     the consumer's destination
     * @param message         the received message, or null when none arrived
     * @param autoAcknowledge whether the session acknowledges messages as they are received
     */
    public static void traceReceive(Environment environment, Session session, Destination destination,
                                    Message message, boolean autoAcknowledge) {
        try {
            BSpan span = tracedSpan(environment);
            if (span == null) {
                return;
            }
            Map<String, String> tags = new HashMap<>();
            tags.put(ActiveMQObservabilityConstants.TAG_EVENT_STAGE, ActiveMQObservabilityConstants.STAGE_RECEIVED);
            tags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME_REASON, ActiveMQObservabilityConstants.NONE);
            tags.put(ActiveMQObservabilityConstants.TAG_DESTINATION_KIND, destinationKind(destination));
            tags.put(ActiveMQObservabilityConstants.TAG_CONSUMER_GROUP,
                    consumerGroup(destinationName(destination), null));
            tags.put(ActiveMQObservabilityConstants.TAG_HANDLER_NAME, ActiveMQObservabilityConstants.NONE);
            if (message == null) {
                tags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME, ActiveMQObservabilityConstants.NONE);
                span.addTags(tags);
                return;
            }
            tags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME, ActiveMQObservabilityConstants.OUTCOME_SUCCESS);
            Map<String, String> messageTags = inboundTags(message, destinationName(destination));
            tags.putAll(messageTags);
            span.addTags(tags);
            // The receive span starts before the message exists, so it links to the send instead of being its child.
            String eventId = messageTags.get(ActiveMQObservabilityConstants.TAG_EVENT_ID);
            Map<String, String> sendContext = traceContextOf(message);
            if (ActiveMQSpanLink.isSupported() && !sendContext.isEmpty()) {
                new ActiveMQSpanLink(sendContext, linkAttributes(eventId,
                        messageTags.get(ActiveMQObservabilityConstants.TAG_DESTINATION_NAME))).addTo(span);
            }
            if (autoAcknowledge) {
                addSettledEvent(span, new SettledMessage(eventId,
                        ActiveMQObservabilityConstants.OUTCOME_ACCEPTED, ActiveMQObservabilityConstants.NONE));
            } else {
                trackHandler(session, eventId, span);
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to trace an ActiveMQ receive", t);
        }
    }

    /**
     * Adds the error type to the span of a call: the error's type, or {@code none} when it succeeded.
     *
     * @param environment the environment of the call
     * @param result      the result the call returns
     */
    public static void traceResult(Environment environment, Object result) {
        try {
            BSpan span = tracedSpan(environment);
            if (span != null) {
                span.addTag(ActiveMQObservabilityConstants.TAG_ERROR_TYPE,
                        errorType(result instanceof BError error ? error : null));
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to trace the result of an ActiveMQ call", t);
        }
    }

    /**
     * Records a message that its session must still settle, in client acknowledge and transacted modes.
     *
     * @param session  the session that received the message
     * @param consumer the consumer that received it, whose redelivery policy decides when it is dead-lettered
     * @param message  the received message
     */
    public static void trackDelivery(Session session, MessageConsumer consumer, Message message) {
        if (!ObserveUtils.isTracingEnabled()) {
            return;
        }
        try {
            forgetOnTransportFailure(session);
            DELIVERIES.computeIfAbsent(session, s -> new Deliveries(maxRedeliveries(consumer)))
                    .track(UnsettledMessage.of(message));
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to track an ActiveMQ delivery", t);
        }
    }

    // The settlement links to the span that received the message: a pull receive or a listener's handler.
    static void trackHandler(Session session, String messageId, BSpan handlerSpan) {
        Deliveries deliveries = DELIVERIES.get(session);
        if (deliveries != null) {
            deliveries.link(messageId, handlerSpan.extractContextAsHttpHeaders());
        }
    }

    /**
     * Settles the session's messages on the span of an acknowledge. A JMS acknowledge settles every message the
     * session has received.
     *
     * @param environment the environment of the acknowledge
     * @param session     the session of the acknowledged message
     * @param failed      whether the acknowledge failed, which releases the messages for redelivery
     */
    public static void traceAcknowledge(Environment environment, Session session, boolean failed) {
        traceSettlement(environment, session,
                deliveries -> settled(deliveries, failed, ActiveMQObservabilityConstants.REASON_ACK_FAILED));
    }

    /**
     * Settles the session's messages on the span of a commit.
     *
     * @param environment the environment of the commit
     * @param session     the committed session
     * @param failed      whether the commit failed, which releases the messages for redelivery
     */
    public static void traceCommit(Environment environment, Session session, boolean failed) {
        traceSettlement(environment, session,
                deliveries -> settled(deliveries, failed, ActiveMQObservabilityConstants.REASON_COMMIT_FAILED));
    }

    /**
     * Settles the session's messages on the span of a rollback: released, or dead-lettered once the redelivery
     * policy's limit is used.
     *
     * @param environment the environment of the rollback
     * @param session     the rolled back session
     */
    public static void traceRollback(Environment environment, Session session) {
        traceSettlement(environment, session, deliveries -> rolledBack(deliveries.settleAll(),
                deliveries.maxRedeliveries(), null, ActiveMQObservabilityConstants.NONE));
    }

    /**
     * Settles the session's messages after a rollback or recover that no call of its own makes, such as the one
     * after onMessage fails. A message the session doesn't track, as in the auto modes, can be given as the one
     * that failed.
     *
     * @param session       the rolled back session
     * @param consumer      the session's consumer, or null
     * @param failedMessage the message whose failure caused the rollback, or null
     * @param failedReason  the outcome reason of that message if it is released
     * @return the settled messages, in the order they were received; empty when tracing is off
     */
    public static List<SettledMessage> settleRolledBack(Session session, MessageConsumer consumer,
                                                        Message failedMessage, String failedReason) {
        if (!ObserveUtils.isTracingEnabled()) {
            return List.of();
        }
        try {
            Deliveries deliveries = DELIVERIES.get(session);
            return deliveries == null ? rolledBack(List.of(), maxRedeliveries(consumer), failedMessage, failedReason)
                    : rolledBack(deliveries.settleAll(), deliveries.maxRedeliveries(), failedMessage, failedReason);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to settle a rolled back ActiveMQ session", t);
            return List.of();
        }
    }

    /**
     * Forgets a session's unsettled messages once something without a span of its own has settled them: closing the
     * session, or the commit or rollback of a transaction block that used it.
     *
     * @param session the session
     */
    public static void forgetUnsettled(Session session) {
        DELIVERIES.remove(session);
    }

    /**
     * Links to the span of a send inside a transaction block, for the block's commit or rollback span.
     *
     * @param environment the environment of the send
     * @param destination the destination of the send
     * @param message     the sent message
     * @return the link, or an empty list when the send isn't traced
     */
    public static List<ActiveMQSpanLink> sendLinks(Environment environment, Destination destination,
                                                   Message message) {
        try {
            BSpan span = tracedSpan(environment);
            if (span == null || !ActiveMQSpanLink.isSupported()) {
                return List.of();
            }
            return List.of(new ActiveMQSpanLink(span.extractContextAsHttpHeaders(),
                    linkAttributes(message.getJMSMessageID(), destinationName(destination))));
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to link an ActiveMQ send to its transaction", t);
            return List.of();
        }
    }

    // The messages a transaction block's commit or rollback settled for one session.
    static List<SettledMessage> settleBlock(Session session, ActiveMQTransactionTrace.Outcome outcome)
            throws JMSException {
        Deliveries deliveries = DELIVERIES.get(session);
        return deliveries == null ? List.of()
                : settledByBlock(deliveries.settleAll(), deliveries.maxRedeliveries(), outcome);
    }

    static List<SettledMessage> settledByBlock(List<UnsettledMessage> unsettled, int maxRedeliveries,
                                               ActiveMQTransactionTrace.Outcome outcome) throws JMSException {
        return switch (outcome) {
            case COMMITTED -> settledAs(unsettled, false, ActiveMQObservabilityConstants.NONE);
            case COMMIT_FAILED -> settledAs(unsettled, true, ActiveMQObservabilityConstants.REASON_COMMIT_FAILED);
            case ROLLED_BACK -> rolledBack(unsettled, maxRedeliveries, null, ActiveMQObservabilityConstants.NONE);
        };
    }

    private static List<SettledMessage> settled(Deliveries deliveries, boolean failed, String failureReason) {
        return settledAs(deliveries.settleAll(), failed, failureReason);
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
        boolean deadLettered = ActiveMQObservabilityConstants.OUTCOME_DEAD_LETTERED.equals(outcome);
        List<SettledMessage> settled = new ArrayList<>(messages.size());
        for (UnsettledMessage message : messages) {
            String reason = deadLettered ? ActiveMQObservabilityConstants.REASON_REDELIVERY_EXHAUSTED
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
        return exhausted ? ActiveMQObservabilityConstants.OUTCOME_DEAD_LETTERED
                : ActiveMQObservabilityConstants.OUTCOME_RELEASED;
    }

    private static void traceSettlement(Environment environment, Session session, Settlement settlement) {
        try {
            Deliveries deliveries = DELIVERIES.get(session);
            if (deliveries == null) {
                // The session tracks nothing: it is in an auto mode, or tracing is off.
                return;
            }
            List<SettledMessage> settled = settlement.settle(deliveries);
            ObserverContext observerContext = tracedContext(environment);
            BSpan span = spanOf(observerContext);
            // A settlement that found nothing to settle has no stage or outcome to report.
            if (span != null && !settled.isEmpty()) {
                tagSettlement(span, settled);
                linkSettled(span, settled, traceContextOfParent(observerContext));
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to trace an ActiveMQ settlement", t);
        }
    }

    // How a call settles a session's tracked messages.
    @FunctionalInterface
    private interface Settlement {
        List<SettledMessage> settle(Deliveries deliveries) throws JMSException;
    }

    // One message: its outcome is the span's. Several: one settled event each, since a span has one outcome.
    static void tagSettlement(BSpan span, List<SettledMessage> settled) {
        Map<String, String> tags = new HashMap<>();
        tags.put(ActiveMQObservabilityConstants.TAG_EVENT_STAGE, ActiveMQObservabilityConstants.STAGE_SETTLED);
        if (settled.size() == 1) {
            SettledMessage message = settled.get(0);
            tags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME, message.outcome());
            tags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME_REASON, message.reason());
            if (message.eventId() != null) {
                tags.put(ActiveMQObservabilityConstants.TAG_EVENT_ID, message.eventId());
            }
        } else {
            settled.forEach(message -> addSettledEvent(span, message));
        }
        span.addTags(tags);
    }

    // A span has one parent but many links, so a settlement links to each message it settles. No link to the handler
    // of the settlement's own delivery: it is already the parent.
    static void linkSettled(BSpan span, List<SettledMessage> settled, Map<String, String> parentContext) {
        if (!ActiveMQSpanLink.isSupported()) {
            return;
        }
        settled.stream().map(SettledMessage::link)
                .filter(link -> link != null && !link.pointsTo(parentContext))
                .limit(ActiveMQObservabilityConstants.MAX_SPAN_LINKS)
                .forEach(link -> link.addTo(span));
    }

    private static Map<String, String> linkAttributes(String eventId, String destinationName) {
        Map<String, String> attributes = new HashMap<>();
        if (eventId != null) {
            attributes.put(ActiveMQObservabilityConstants.TAG_EVENT_ID, eventId);
        }
        if (destinationName != null) {
            attributes.put(ActiveMQObservabilityConstants.TAG_DESTINATION_NAME, destinationName);
        }
        return attributes;
    }

    private static Map<String, String> traceContextOfParent(ObserverContext observerContext) {
        BSpan parentSpan = spanOf(observerContext.getParent());
        return parentSpan == null ? Map.of() : parentSpan.extractContextAsHttpHeaders();
    }

    // ActiveMQ hands back what a session had in progress when its transport fails (a failover reconnect included),
    // and the broker redelivers it, so the connection's sessions have nothing left to settle.
    private static void forgetOnTransportFailure(Session session) {
        if (session instanceof ActiveMQSession activeMQSession) {
            ActiveMQConnection connection = activeMQSession.getConnection();
            if (LISTENED_CONNECTIONS.add(connection)) {
                connection.addTransportListener(new TransportFailureListener(connection));
            }
        }
    }

    private static void forgetSessionsOf(ActiveMQConnection connection) {
        DELIVERIES.keySet().removeIf(session -> session instanceof ActiveMQSession activeMQSession
                && activeMQSession.getConnection() == connection);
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
            forget();
        }

        @Override
        public void transportInterupted() {
            forget();
        }

        @Override
        public void transportResumed() {
        }

        private void forget() {
            ActiveMQConnection failed = connection.get();
            if (failed != null) {
                forgetSessionsOf(failed);
            }
        }
    }

    // The settlement of a message that has no span of its own, or one of several a call settles.
    static void addSettledEvent(BSpan span, SettledMessage message) {
        AttributesBuilder attributes = Attributes.builder()
                .put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME, message.outcome())
                .put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME_REASON, message.reason());
        if (message.eventId() != null) {
            attributes.put(ActiveMQObservabilityConstants.TAG_EVENT_ID, message.eventId());
        }
        span.addEvent(ActiveMQObservabilityConstants.SPAN_EVENT_SETTLED, attributes.build());
    }

    private static int maxRedeliveries(MessageConsumer consumer) {
        return consumer instanceof ActiveMQMessageConsumer activeMQConsumer
                ? activeMQConsumer.getRedeliveryPolicy().getMaximumRedeliveries()
                : RedeliveryPolicy.NO_MAXIMUM_REDELIVERIES;
    }

    // Null when tracing is off or the call is not observed.
    private static BSpan tracedSpan(Environment environment) {
        return spanOf(tracedContext(environment));
    }

    private static ObserverContext tracedContext(Environment environment) {
        return ObserveUtils.isTracingEnabled() ? observedContext(environment) : null;
    }

    private static BSpan spanOf(ObserverContext observerContext) {
        return observerContext == null ? null : observerContext.getSpan();
    }

    private static void setCallTags(ObserverContext observerContext, Connection connection, String type,
                                    String destinationTemplate) {
        standardTags(connection, type).forEach(observerContext::addTag);
        observerContext.addTag(ActiveMQObservabilityConstants.TAG_DESTINATION_TEMPLATE, destinationTemplate);
    }

    // Null when observability is off or the call is not observed. A new context is not created: one without a span
    // becomes the parent of the next observed call on the strand, which then fails to start.
    private static ObserverContext observedContext(Environment environment) {
        return ObserveUtils.isObservabilityEnabled()
                ? ObserveUtils.getObserverContextOfCurrentFrame(environment) : null;
    }

    /**
     * The unsettled messages of one session, by message ID in the order they arrived. A JMS acknowledge, commit or
     * rollback settles all of them, so only the whole list is taken. It is bounded, dropping the oldest, so that a
     * session that never settles can't grow it without limit.
     */
    static final class Deliveries {

        private final Map<String, UnsettledMessage> messages = new LinkedHashMap<>();
        private final int maxRedeliveries;

        Deliveries(int maxRedeliveries) {
            this.maxRedeliveries = maxRedeliveries;
        }

        synchronized void track(UnsettledMessage message) {
            // A message tracked again is the newest, which a rollback's outcome depends on.
            messages.remove(message.messageId());
            messages.put(message.messageId(), message);
            Iterator<String> oldest = messages.keySet().iterator();
            while (messages.size() > ActiveMQObservabilityConstants.MAX_TRACKED_DELIVERIES) {
                oldest.next();
                oldest.remove();
            }
        }

        // Links a tracked message's settlement to another span, keeping its place in the order.
        synchronized void link(String messageId, Map<String, String> linkContext) {
            messages.computeIfPresent(messageId, (id, message) -> message.linkedTo(linkContext));
        }

        synchronized List<UnsettledMessage> settleAll() {
            List<UnsettledMessage> settled = new ArrayList<>(messages.values());
            messages.clear();
            return settled;
        }

        int maxRedeliveries() {
            return maxRedeliveries;
        }

        synchronized int size() {
            return messages.size();
        }
    }
}
