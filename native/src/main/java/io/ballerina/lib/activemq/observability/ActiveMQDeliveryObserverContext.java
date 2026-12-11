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

import io.ballerina.lib.activemq.observability.ActiveMQSettlementUtil.SettledMessage;
import io.ballerina.runtime.observability.ObservabilityConstants;
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.tracer.BSpan;
import jakarta.jms.Connection;
import jakarta.jms.Message;
import jakarta.jms.Session;

import java.lang.ref.WeakReference;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.logging.Level;
import java.util.logging.Logger;

import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.inboundTags;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.runtimeTags;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.serverTags;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.traceContextOf;
import static io.ballerina.lib.activemq.util.ActiveMQConstants.ON_MESSAGE_METHOD;

/**
 * Observer context of one listener delivery, which makes the handler span a child of the send span.
 * <p>
 * It reads the message, so it is created on the delivery thread: a JMS session and its messages are not thread-safe.
 *
 * @since 0.1.0
 */
public class ActiveMQDeliveryObserverContext extends ActiveMQObserverContext {

    private static final Logger LOGGER = Logger.getLogger(ActiveMQDeliveryObserverContext.class.getName());

    // Added to the handler span only: as observer context tags they would also tag the runtime's metrics.
    private final Map<String, String> spanTags = new HashMap<>();
    private final WeakReference<Session> session;
    // The message the session must still settle, in client acknowledge and transacted modes.
    private String trackedMessageId;

    /**
     * Creates the observer context of a handler call.
     *
     * @param connection      the listener's connection
     * @param session         the service's session
     * @param source          the service, with the handler being called ({@code onMessage} or {@code onError})
     * @param autoAcknowledge whether the session acknowledges messages itself (auto or dups-ok mode)
     * @param message         the message being handled, or null when the call has none
     * @param settled         the messages a rollback or recover settled before the handler was called; the handled
     *                        message's own outcome among them goes on the span
     */
    public ActiveMQDeliveryObserverContext(Connection connection, Session session, EventSource source,
                                           boolean autoAcknowledge, Message message, List<SettledMessage> settled) {
        this.session = new WeakReference<>(session);
        try {
            runtimeTags(source.type(), source.destinationTemplate()).forEach(this::addTag);
            // The broker goes on the handler span only: as a context tag it would also label the runtime's metrics.
            spanTags.putAll(serverTags(connection));
            spanTags.put(ActiveMQObservabilityConstants.TAG_HANDLER_NAME, source.handlerName());
            spanTags.put(ActiveMQObservabilityConstants.TAG_DESTINATION_KIND, source.destinationKind());
            spanTags.put(ActiveMQObservabilityConstants.TAG_CONSUMER_GROUP, source.consumerGroup());
            if (!ObserveUtils.isTracingEnabled()) {
                return;
            }
            if (message == null) {
                return;
            }
            Map<String, String> traceContext = traceContextOf(message);
            if (!traceContext.isEmpty()) {
                addProperty(ObservabilityConstants.PROPERTY_TRACE_PROPERTIES, traceContext);
            }
            spanTags.putAll(inboundTags(message, source.destinationTemplate()));
            // What the rollback or recover before onError did with the handled message; the other messages it
            // handed back are counted in event_total.
            String messageId = spanTags.get(ActiveMQObservabilityConstants.TAG_EVENT_ID);
            settled.stream().filter(settledMessage -> Objects.equals(settledMessage.eventId(), messageId))
                    .findFirst().ifPresent(settledMessage -> {
                        spanTags.put(ActiveMQObservabilityConstants.TAG_EVENT_STAGE,
                                ActiveMQObservabilityConstants.STAGE_SETTLED);
                        spanTags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME, settledMessage.outcome());
                        spanTags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME_REASON,
                                settledMessage.reason());
                    });
            if (ON_MESSAGE_METHOD.equals(source.handlerName())) {
                spanTags.put(ActiveMQObservabilityConstants.TAG_EVENT_STAGE,
                        ActiveMQObservabilityConstants.STAGE_RECEIVED);
                spanTags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME,
                        ActiveMQObservabilityConstants.OUTCOME_SUCCESS);
                spanTags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME_REASON,
                        ActiveMQObservabilityConstants.NONE);
                // In the auto modes the session settles the message once the handler has ended, so the outcome
                // isn't known while this span is open: it is counted in the metrics, and the onError span reports
                // a failed handler's settlement. The other modes settle it later, on a call that links to this span.
                if (!autoAcknowledge) {
                    trackedMessageId = spanTags.get(ActiveMQObservabilityConstants.TAG_EVENT_ID);
                }
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to observe an ActiveMQ delivery", t);
        }
    }

    @Override
    public void setSpan(BSpan span) {
        super.setSpan(span);
        if (span == null) {
            return;
        }
        try {
            span.addTags(spanTags);
            Session deliverySession = session.get();
            if (trackedMessageId != null && deliverySession != null) {
                ActiveMQSettlementUtil.trackHandler(deliverySession, trackedMessageId, span);
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to tag an ActiveMQ handler span", t);
        }
    }
}
