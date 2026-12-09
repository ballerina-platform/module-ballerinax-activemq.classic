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

import io.ballerina.lib.activemq.observability.ActiveMQSettlementUtil.SettledBatch;
import io.ballerina.lib.activemq.observability.ActiveMQSettlementUtil.SettledMessage;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.ObserverContext;
import io.ballerina.runtime.observability.tracer.BSpan;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import jakarta.jms.Connection;
import jakarta.jms.Destination;
import jakarta.jms.Message;
import jakarta.jms.Session;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;

import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.consumerGroup;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.destinationKind;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.destinationName;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.destinationTemplate;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.errorType;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.inboundTags;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.outboundTags;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.runtimeTags;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.sentTags;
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
     * Writes the trace context of the send's span into the message, and adds the message's tags to the span. Called
     * just before the message is sent. A message that already has a {@code traceparent} keeps the trace context the
     * user set. Otherwise each field the user set, such as their own {@code baggage}, is kept, and only the missing
     * ones are written.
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
     * Adds the stage, outcome and error type to the span of a send. A successful transacted send is only published
     * when the transaction commits, so it has no stage of its own.
     *
     * @param environment the environment of the send
     * @param result      the result of the send: null, or the error it returns
     * @param transacted  whether the send is published later, when its transaction commits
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
                ActiveMQSettlementUtil.trackHandler(session, eventId, span);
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

    // Reports a settlement on the span of the call that made it. One that found nothing to settle has no stage or
    // outcome to report.
    static void traceSettled(Environment environment, SettledBatch batch) {
        ObserverContext observerContext = tracedContext(environment);
        BSpan span = spanOf(observerContext);
        List<SettledMessage> settled = batch.messages();
        if (span != null && !settled.isEmpty()) {
            tagSettlement(span, batch);
            linkSettled(span, settled, traceContextOfParent(observerContext));
        }
    }

    // One message: its outcome is the span's. Several: one settled event each, since a span has one outcome.
    static void tagSettlement(BSpan span, SettledBatch batch) {
        List<SettledMessage> settled = batch.messages();
        Map<String, String> tags = new HashMap<>();
        tags.put(ActiveMQObservabilityConstants.TAG_EVENT_STAGE, ActiveMQObservabilityConstants.STAGE_SETTLED);
        putBatchSize(tags, batch);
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

    // How many messages one call settled, when it settled several. Left out when the session dropped a message at the
    // tracking limit: the call settled that one too, so the count would be wrong.
    static void putBatchSize(Map<String, String> tags, SettledBatch batch) {
        if (batch.messages().size() > 1 && batch.complete()) {
            tags.put(ActiveMQObservabilityConstants.TAG_EVENT_BATCH_SIZE, String.valueOf(batch.messages().size()));
        }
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

    static Map<String, String> linkAttributes(String eventId, String destinationName) {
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
        runtimeTags(connection, type, destinationTemplate).forEach(observerContext::addTag);
    }

    // Null when observability is off or the call is not observed. A new context is not created: one without a span
    // becomes the parent of the next observed call on the strand, which then fails to start.
    private static ObserverContext observedContext(Environment environment) {
        return ObserveUtils.isObservabilityEnabled()
                ? ObserveUtils.getObserverContextOfCurrentFrame(environment) : null;
    }
}
