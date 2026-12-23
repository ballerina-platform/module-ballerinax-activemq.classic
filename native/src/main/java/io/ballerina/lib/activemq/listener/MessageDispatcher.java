/*
 * Copyright (c) 2025, WSO2 LLC. (http://www.wso2.com)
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

package io.ballerina.lib.activemq.listener;

import io.ballerina.lib.activemq.observability.ActiveMQDeliveryObserverContext;
import io.ballerina.lib.activemq.observability.ActiveMQMetricsUtil;
import io.ballerina.lib.activemq.observability.ActiveMQObservabilityConstants;
import io.ballerina.lib.activemq.observability.ActiveMQSettlementUtil;
import io.ballerina.lib.activemq.observability.ActiveMQSettlementUtil.SettledMessage;
import io.ballerina.lib.activemq.observability.EventSource;
import io.ballerina.lib.activemq.util.ActiveMQDatabindingException;
import io.ballerina.lib.activemq.util.DataBindingLog;
import io.ballerina.lib.activemq.util.MessageMapper;
import io.ballerina.lib.activemq.util.SessionTransactionContext;
import io.ballerina.runtime.api.Runtime;
import io.ballerina.runtime.api.concurrent.StrandMetadata;
import io.ballerina.runtime.api.creators.ValueCreator;
import io.ballerina.runtime.api.types.Parameter;
import io.ballerina.runtime.api.types.RecordType;
import io.ballerina.runtime.api.types.RemoteMethodType;
import io.ballerina.runtime.api.types.Type;
import io.ballerina.runtime.api.types.TypeTags;
import io.ballerina.runtime.api.utils.TypeUtils;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.observability.ObservabilityConstants;
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.metrics.Gauge;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import org.apache.activemq.ActiveMQMessageConsumer;
import org.apache.activemq.RedeliveryPolicy;
import org.apache.activemq.command.ActiveMQMessage;

import java.io.PrintStream;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import static io.ballerina.lib.activemq.listener.Caller.NATIVE_CONNECTION;
import static io.ballerina.lib.activemq.listener.Caller.NATIVE_DESTINATION_NAME;
import static io.ballerina.lib.activemq.listener.Caller.NATIVE_SESSION;
import static io.ballerina.lib.activemq.listener.Caller.NATIVE_TRANSACTION_CONTEXT;
import static io.ballerina.lib.activemq.util.ActiveMQConstants.ACTIVEMQ_ERROR;
import static io.ballerina.lib.activemq.util.ActiveMQConstants.AUTO_ACKNOWLEDGE_MODE;
import static io.ballerina.lib.activemq.util.ActiveMQConstants.BCALLER_NAME;
import static io.ballerina.lib.activemq.util.ActiveMQConstants.DUPS_OK_ACKNOWLEDGE_MODE;
import static io.ballerina.lib.activemq.util.ActiveMQConstants.ON_ERROR_METHOD;
import static io.ballerina.lib.activemq.util.ActiveMQConstants.ON_MESSAGE_METHOD;
import static io.ballerina.lib.activemq.util.CommonUtils.createError;
import static io.ballerina.lib.activemq.util.ModuleUtils.getModule;

/** Dispatches JMS messages to the service; onMessage runs on the calling thread (ActiveMQ ties redelivery to it). */
public class MessageDispatcher {
    private static final PrintStream ERR_OUT = System.err;
    // The onMessage strand properties of each delivery thread; see deliveryProperties.
    private static final ThreadLocal<Map<String, Object>> DELIVERY_PROPERTIES = ThreadLocal.withInitial(HashMap::new);

    private final Runtime ballerinaRuntime;
    private final Service nativeService;
    private final Connection connection;
    private final Session session;
    private final MessageConsumer consumer;
    private final String destinationName;
    // Auto and dups-ok sessions acknowledge a message themselves once onMessage returns normally.
    private final boolean autoAcknowledge;
    private final EventSource eventSource;
    private final SessionTransactionContext transactionContext;
    private final OnErrorCallback onErrorCallback = new OnErrorCallback();

    /**
     * Creates a new message dispatcher.
     *
     * @param ballerinaRuntime  the Ballerina runtime for invoking service methods
     * @param nativeService     the wrapped Ballerina service
     * @param connection        the listener's JMS connection
     * @param session           the JMS session for creating caller objects
     * @param consumer          the consumer that delivers to the service
     * @param transacted        whether the session is transacted
     */
    MessageDispatcher(Runtime ballerinaRuntime, Service nativeService, Connection connection, Session session,
                      MessageConsumer consumer, boolean transacted) {
        this.ballerinaRuntime = ballerinaRuntime;
        this.nativeService = nativeService;
        this.connection = connection;
        this.session = session;
        this.consumer = consumer;
        ServiceConfig serviceConfig = nativeService.getServiceConfig();
        this.destinationName = destinationNameOf(serviceConfig);
        this.eventSource = eventSourceOf(serviceConfig, destinationName);
        String ackMode = serviceConfig.ackMode();
        this.autoAcknowledge = AUTO_ACKNOWLEDGE_MODE.equals(ackMode) || DUPS_OK_ACKNOWLEDGE_MODE.equals(ackMode);
        this.transactionContext = transacted
                ? new SessionTransactionContext(session, new Object(), "service's session", true,
                ActiveMQObservabilityConstants.TYPE_LISTENER) : null;
    }

    /** Associates this dispatcher with its MessageReceiver, so a failing onError handler can stop delivery. */
    public void setReceiver(MessageReceiver receiver) {
        this.onErrorCallback.setReceiver(receiver);
    }

    /**
     * Dispatches a message to onMessage. If onMessage returns an error or panics, or the message can't be bound,
     * the session's unsettled messages are handed back for redelivery; a message onMessage already acknowledged or
     * committed stays settled. Once the redelivery policy is used up, the broker's dead-letter policy decides what
     * happens to them: a non-durable topic subscription's message is discarded rather than dead-lettered. A
     * returned error and a binding failure go to onError, whose span reports the settlement; a panic is logged.
     */
    public void onMessage(Message message) {
        ActiveMQMetricsUtil.recordReceived(connection, eventSource, message, false);
        if (!autoAcknowledge) {
            ActiveMQSettlementUtil.trackDelivery(session, consumer, eventSource, message);
        }
        Throwable failure;
        BError panic = null;
        try {
            boolean isConcurrentSafe = nativeService.isOnMessageMethodIsolated();
            // Without observability the strand needs no properties, so the arguments are built on this thread.
            Object[] params = ObserveUtils.isObservabilityEnabled() ? createOnMessageParams(message)
                    : getOnMessageParams(message);
            StrandMetadata metadata = new StrandMetadata(isConcurrentSafe, deliveryProperties(message));
            // In the auto modes the session settles the message once onMessage ends; until then it is in flight.
            Gauge inflight = autoAcknowledge ? ActiveMQMetricsUtil.handlerStarted(connection, eventSource) : null;
            Object result;
            try {
                result = ballerinaRuntime.callMethod(
                        nativeService.getConsumerService(), ON_MESSAGE_METHOD, metadata, params);
            } finally {
                ActiveMQMetricsUtil.handlerFinished(inflight);
            }
            if (!(result instanceof BError bError)) {
                if (autoAcknowledge) {
                    // Returning normally lets the session acknowledge it.
                    ActiveMQMetricsUtil.recordAccepted(connection, eventSource, message);
                }
                return;
            }
            failure = bError;
        } catch (BError bError) {
            failure = bError;
            panic = bError;
        } catch (ActiveMQDatabindingException e) {
            DataBindingLog.print(message, hasRedeliveriesLeft(message) ? "is handed back for redelivery"
                    : "has no redeliveries left, so the broker's dead-letter policy applies to it", e);
            failure = e;
        } catch (JMSException e) {
            failure = e;
        }
        List<SettledMessage> settled = handBack(message, failure);
        if (panic != null) {
            // No handler span is left to report the settlement on.
            panic.printStackTrace();
        } else {
            onError(failure, observedProperties(ON_ERROR_METHOD, message, settled));
        }
        throw new ActiveMQMessageProcessingException(failure);
    }

    private boolean hasRedeliveriesLeft(Message message) {
        int limit = ((ActiveMQMessageConsumer) consumer).getRedeliveryPolicy().getMaximumRedeliveries();
        return limit == RedeliveryPolicy.NO_MAXIMUM_REDELIVERIES
                || ((ActiveMQMessage) message).getRedeliveryCounter() < limit;
    }

    /**
     * Hands back a message that onMessage failed on, and settles it.
     *
     * @return the messages that were settled
     */
    private List<SettledMessage> handBack(Message message, Throwable failure) {
        String reason = failure instanceof ActiveMQDatabindingException
                ? ActiveMQObservabilityConstants.REASON_VALIDATION_FAILED : ActiveMQObservabilityConstants.NONE;
        // A session that tracks its messages knows whether the handler settled this one before it failed; a
        // message the handler never got, or one in the auto modes, is given as the failed message.
        Message failedMessage = autoAcknowledge || !(failure instanceof BError) ? message : null;
        return undoDelivery() ? settleRolledBack(failedMessage, reason) : List.of();
    }

    /**
     * The strand properties of an onMessage call. onMessage runs on the delivery thread, because ActiveMQ holds the
     * consumer's lock there until it returns, and a Caller's settlement from another thread would wait on it for
     * ever. The runtime runs a call on the strand its thread already has, and that strand keeps the properties map
     * it was created with. So each delivery thread passes the same map, and each delivery puts its observer context
     * into it: the strand the thread's first onMessage created then sees the context of the message being handled.
     */
    private Map<String, Object> deliveryProperties(Message message) {
        Map<String, Object> properties = DELIVERY_PROPERTIES.get();
        Map<String, Object> observed = observedProperties(ON_MESSAGE_METHOD, message, List.of());
        if (observed == null) {
            properties.remove(ObservabilityConstants.KEY_OBSERVER_CONTEXT);
        } else {
            properties.putAll(observed);
        }
        return properties;
    }

    /**
     * With observability on, creates the onMessage arguments on another thread, so that onMessage is the first
     * Ballerina call on the delivery thread: building the message record runs its default values, which would give
     * the delivery thread a strand without the properties of {@link #deliveryProperties}. The delivery thread waits,
     * so the message isn't read by two threads at once.
     */
    private Object[] createOnMessageParams(Message message) throws JMSException {
        CompletableFuture<Object[]> created = new CompletableFuture<>();
        Thread.startVirtualThread(() -> {
            try {
                created.complete(getOnMessageParams(message));
            } catch (Throwable t) {
                created.completeExceptionally(t);
            }
        });
        try {
            return created.join();
        } catch (CompletionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof JMSException jmsException) {
                throw jmsException;
            }
            if (cause instanceof ActiveMQDatabindingException bindingException) {
                throw bindingException;
            }
            if (cause instanceof BError bError) {
                throw bError;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException("Failed to create the onMessage arguments", cause);
        }
    }

    /**
     * The strand properties of a handler call: its observer context, which carries the message's trace context so
     * that the handler span is a child of the send span. Null when observability is off.
     */
    private Map<String, Object> observedProperties(String handlerName, Message message,
                                                   List<SettledMessage> settled) {
        if (!ObserveUtils.isObservabilityEnabled()) {
            return null;
        }
        Map<String, Object> properties = new HashMap<>();
        properties.put(ObservabilityConstants.KEY_OBSERVER_CONTEXT,
                new ActiveMQDeliveryObserverContext(connection, session, eventSource.withHandler(handlerName),
                        autoAcknowledge, message, settled));
        return properties;
    }

    // The messages a rollback or recover of the session released or dead-lettered.
    private List<SettledMessage> settleRolledBack(Message failedMessage, String failedReason) {
        return ActiveMQSettlementUtil.settleRolledBack(session, consumer, eventSource, failedMessage, failedReason);
    }

    private static EventSource eventSourceOf(ServiceConfig serviceConfig, String destinationName) {
        TopicConfig topicConfig = serviceConfig instanceof TopicConfig config ? config : null;
        String destinationKind = topicConfig != null ? ActiveMQObservabilityConstants.DESTINATION_KIND_TOPIC
                : ActiveMQObservabilityConstants.DESTINATION_KIND_QUEUE;
        String subscriberName = topicConfig != null && Listener.DURABLE.equals(topicConfig.consumerType())
                ? topicConfig.subscriberName() : null;
        return EventSource.listener(destinationName, destinationKind, subscriberName, ON_MESSAGE_METHOD);
    }

    /**
     * Hands back what the session hasn't settled after onMessage failed, so it is redelivered under the redelivery
     * policy. ActiveMQ only does this itself for auto-ack sessions, once onMessage throws; in
     * transacted and client-ack sessions the next commit/acknowledge would otherwise remove it.
     *
     * @return whether the session's unsettled messages were handed back now
     */
    private boolean undoDelivery() {
        if (transactionContext != null) {
            return rollbackFailedDelivery();
        }
        try {
            if (session.getAcknowledgeMode() == Session.CLIENT_ACKNOWLEDGE) {
                session.recover();
            }
            // In the auto modes, ActiveMQ rolls the delivery back itself once onMessage throws. A topic service in
            // DUPS_OK_ACKNOWLEDGE mode has an AUTO_ACKNOWLEDGE session (see Listener.attach), so this covers it too.
            return true;
        } catch (JMSException e) {
            ERR_OUT.println("Failed to roll back the message after a processing failure: " + e.getMessage());
            return false;
        }
    }

    /**
     * Rolls back a transacted session after onMessage fails, so the next commit doesn't acknowledge the message.
     *
     * @return whether the session was rolled back now: not when it isn't transacted, or a transaction will roll it
     *         back
     */
    private boolean rollbackFailedDelivery() {
        if (transactionContext == null) {
            return false;
        }
        try {
            return transactionContext.rollbackUnsettled();
        } catch (JMSException e) {
            ERR_OUT.println("Failed to roll back the message after a processing failure: " + e.getMessage());
            return false;
        }
    }

    /**
     * Thrown back to ActiveMQ so the message is handed back. It deliberately has no cause: once redeliveries run
     * out, ActiveMQ sends this exception to the broker in the poison ack, and the broker closes the whole
     * connection if it can't rebuild a cause, such as the ClassNotFoundException behind an untrusted
     * ObjectMessage. The failure's description is kept in the message, which the broker records on the
     * dead-lettered message as dlqDeliveryFailureCause.
     */
    private static final class ActiveMQMessageProcessingException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        ActiveMQMessageProcessingException(Throwable failure) {
            super(String.valueOf(failure));
        }
    }

    /** Builds the onMessage argument array, converting Message via the same typed binding receive() uses. */
    private Object[] getOnMessageParams(Message message) throws JMSException {
        Parameter[] parameters = this.nativeService.getOnMessageMethod().getParameters();
        Object[] args = new Object[parameters.length];
        int idx = 0;
        for (Parameter param: parameters) {
            Type referredType = TypeUtils.getReferredType(param.type);
            switch (referredType.getTag()) {
                case TypeTags.OBJECT_TYPE_TAG:
                    args[idx++] = getCaller();
                    break;
                case TypeTags.RECORD_TYPE_TAG:
                    BMap<BString, Object> bMessage = bindMessage(message, (RecordType) referredType);
                    bMessage.addNativeData(MessageMapper.NATIVE_SESSION, session);
                    if (transactionContext != null) {
                        bMessage.addNativeData(NATIVE_TRANSACTION_CONTEXT, transactionContext);
                    }
                    args[idx++] = bMessage;
                    break;
                default:
                    throw new IllegalStateException("Unsupported parameter type: " + referredType);

            }
        }
        return args;
    }

    // Timed for event_databinding_duration_seconds: it runs before onMessage, so the handler's timing misses it.
    private BMap<BString, Object> bindMessage(Message message, RecordType recordType) throws JMSException {
        long start = System.nanoTime();
        boolean bound = false;
        try {
            BMap<BString, Object> bMessage = MessageMapper.toBallerinaMessage(message, recordType);
            bound = true;
            return bMessage;
        } finally {
            ActiveMQMetricsUtil.recordDataBinding(connection, eventSource, System.nanoTime() - start, !bound);
        }
    }

    /**
     * Creates a Ballerina Caller object with its transaction context attached as native data.
     *
     * @return the Ballerina Caller object
     */
    private BObject getCaller() {
        BObject caller = ValueCreator.createObjectValue(getModule(), BCALLER_NAME);
        caller.addNativeData(NATIVE_CONNECTION, connection);
        caller.addNativeData(NATIVE_DESTINATION_NAME, destinationName);
        caller.addNativeData(NATIVE_SESSION, session);
        if (transactionContext != null) {
            caller.addNativeData(NATIVE_TRANSACTION_CONTEXT, transactionContext);
        }
        return caller;
    }

    private static String destinationNameOf(ServiceConfig serviceConfig) {
        if (serviceConfig instanceof QueueConfig queueConfig) {
            return queueConfig.queueName();
        }
        return serviceConfig instanceof TopicConfig topicConfig ? topicConfig.topicName() : null;
    }

    /**
     * Dispatches an error to the Ballerina service's onError method (if defined). This method
     * spawns a virtual thread to invoke the error handler asynchronously. If no error handler is
     * defined, the error is printed to stderr.
     *
     * @param t  the throwable/error that occurred
     */
    public void onError(Throwable t) {
        onError(t, observedProperties(ON_ERROR_METHOD, null, List.of()));
    }

    // The properties are built by the caller, on the delivery thread, because they read the message.
    private void onError(Throwable t, Map<String, Object> properties) {
        Thread.startVirtualThread(() -> {
            try {
                ERR_OUT.println("Unexpected error occurred while message processing: " + t.getMessage());
                Optional<RemoteMethodType> onError = nativeService.getOnError();
                if (onError.isEmpty()) {
                    t.printStackTrace();
                    return;
                }
                String message = t.getMessage() != null ? t.getMessage() : "Failed to fetch the message";
                BError error = createError(ACTIVEMQ_ERROR, message, t);
                boolean isConcurrentSafe = nativeService.isOnErrorMethodIsolated();
                StrandMetadata metadata = new StrandMetadata(isConcurrentSafe, properties);
                Object result = ballerinaRuntime.callMethod(
                        nativeService.getConsumerService(), ON_ERROR_METHOD, metadata, error);
                onErrorCallback.notifySuccess(result);
            } catch (BError err) {
                onErrorCallback.notifyFailure(err);
            }
        });
    }
}
