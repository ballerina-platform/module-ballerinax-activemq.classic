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

import io.ballerina.lib.activemq.observability.ActiveMQTracingUtil.SettledMessage;
import io.ballerina.runtime.observability.ObservabilityConstants;
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.tracer.BSpan;
import jakarta.jms.Connection;
import jakarta.jms.Message;
import jakarta.jms.Session;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;

import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.consumerGroup;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.destinationTemplate;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.inboundTags;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.standardTags;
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
    // Messages settled without a call of their own while this handler had them: one settled event each.
    private final List<SettledMessage> settledMessages = new ArrayList<>();
    private final WeakReference<Session> session;
    // The message the session must still settle, in client acknowledge and transacted modes.
    private String trackedMessageId;

    /**
     * Creates the observer context of a handler call.
     *
     * @param connection  the listener's connection
     * @param session     the service's session
     * @param service     the service the handler belongs to
     * @param handlerName {@code onMessage} or {@code onError}
     * @param message     the message being handled, or null when the call has none
     * @param settled     the messages a rollback or recover settled before the handler was called
     */
    public ActiveMQDeliveryObserverContext(Connection connection, Session session, ObservedService service,
                                           String handlerName, Message message, List<SettledMessage> settled) {
        this.session = new WeakReference<>(session);
        try {
            standardTags(connection, ActiveMQObservabilityConstants.TYPE_LISTENER).forEach(this::addTag);
            addTag(ActiveMQObservabilityConstants.TAG_DESTINATION_TEMPLATE,
                    destinationTemplate(service.destinationName()));
            spanTags.put(ActiveMQObservabilityConstants.TAG_HANDLER_NAME, handlerName);
            spanTags.put(ActiveMQObservabilityConstants.TAG_DESTINATION_KIND, service.destinationKind());
            spanTags.put(ActiveMQObservabilityConstants.TAG_CONSUMER_GROUP,
                    consumerGroup(service.destinationName(), service.subscriberName()));
            if (!ObserveUtils.isTracingEnabled()) {
                return;
            }
            settledMessages.addAll(settled);
            if (message == null) {
                return;
            }
            Map<String, String> traceContext = traceContextOf(message);
            if (!traceContext.isEmpty()) {
                addProperty(ObservabilityConstants.PROPERTY_TRACE_PROPERTIES, traceContext);
            }
            spanTags.putAll(inboundTags(message, service.destinationName()));
            if (ON_MESSAGE_METHOD.equals(handlerName)) {
                spanTags.put(ActiveMQObservabilityConstants.TAG_EVENT_STAGE,
                        ActiveMQObservabilityConstants.STAGE_RECEIVED);
                spanTags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME,
                        ActiveMQObservabilityConstants.OUTCOME_SUCCESS);
                spanTags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME_REASON,
                        ActiveMQObservabilityConstants.NONE);
                if (service.autoAcknowledge()) {
                    // The handler runs only once the payload is bound, and the session then acknowledges the
                    // message however the handler ends.
                    settledMessages.add(new SettledMessage(spanTags.get(ActiveMQObservabilityConstants.TAG_EVENT_ID),
                            ActiveMQObservabilityConstants.OUTCOME_ACCEPTED, ActiveMQObservabilityConstants.NONE));
                } else {
                    // The session settles it later, on a call that links to this handler's span.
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
            settledMessages.forEach(message -> ActiveMQTracingUtil.addSettledEvent(span, message));
            Session deliverySession = session.get();
            if (trackedMessageId != null && deliverySession != null) {
                ActiveMQTracingUtil.trackHandler(deliverySession, trackedMessageId, span);
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to tag an ActiveMQ handler span", t);
        }
    }
}
