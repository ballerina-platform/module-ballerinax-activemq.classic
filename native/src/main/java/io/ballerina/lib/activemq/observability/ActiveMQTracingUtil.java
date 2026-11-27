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
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.ObserverContext;
import io.ballerina.runtime.observability.tracer.BSpan;
import jakarta.jms.Connection;
import jakarta.jms.Destination;
import jakarta.jms.Message;

import java.util.logging.Level;
import java.util.logging.Logger;

import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.destinationTemplate;
import static io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.standardTags;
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
     * Writes the trace context of the call's span into an outgoing message, replacing any the user set.
     *
     * @param environment the environment of the send
     * @param message     the message about to be sent
     */
    public static void injectTraceContext(Environment environment, Message message) {
        try {
            BSpan span = ObserveUtils.isTracingEnabled() ? spanOf(observedContext(environment)) : null;
            if (span != null) {
                writeTraceContext(message, span.extractContextAsHttpHeaders());
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to inject trace context into an ActiveMQ message", t);
        }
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
}
