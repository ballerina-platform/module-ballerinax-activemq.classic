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

package io.ballerina.lib.activemq.consumer;

import io.ballerina.lib.activemq.observability.ActiveMQConnectionObserver;
import io.ballerina.lib.activemq.observability.ActiveMQMetricsUtil;
import io.ballerina.lib.activemq.observability.ActiveMQObservabilityConstants;
import io.ballerina.lib.activemq.observability.ActiveMQSettlementUtil;
import io.ballerina.lib.activemq.observability.ActiveMQTracingUtil;
import io.ballerina.lib.activemq.observability.EventSource;
import io.ballerina.lib.activemq.util.ActiveMQDatabindingException;
import io.ballerina.lib.activemq.util.ConnectionFactoryUtils;
import io.ballerina.lib.activemq.util.DataBindingLog;
import io.ballerina.lib.activemq.util.MessageMapper;
import io.ballerina.lib.activemq.util.SessionResourceUtils;
import io.ballerina.lib.activemq.util.SessionTransactionContext;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.api.values.BTypedesc;
import io.ballerina.runtime.transactions.TransactionResourceManager;
import jakarta.jms.Connection;
import jakarta.jms.Destination;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;
import org.apache.activemq.ActiveMQConnectionFactory;

import java.util.function.Consumer;

import static io.ballerina.lib.activemq.util.ActiveMQConstants.ACTIVEMQ_ERROR;
import static io.ballerina.lib.activemq.util.CommonUtils.createError;
import static io.ballerina.lib.activemq.util.CommonUtils.getAcknowledgementMode;

/** Native MessageConsumer impl; sessionLock serializes session-level calls since a JMS Session isn't thread-safe. */
public final class Actions {

    private Actions() {
    }

    static final String NATIVE_STATE = "native.state";

    private static final class ConsumerState {
        final Connection connection;
        final Session session;
        final MessageConsumer consumer;
        final Destination destination;
        final Object sessionLock = new Object();
        final SessionTransactionContext transactionContext;
        // Auto and dups-ok sessions acknowledge a message as it is received.
        final boolean autoAcknowledge;
        // What the consumer's events are counted under.
        final EventSource eventSource;
        volatile boolean closed = false;

        ConsumerState(Connection connection, Session session, MessageConsumer consumer, Destination destination,
                      int sessionMode) {
            this.connection = connection;
            this.session = session;
            this.consumer = consumer;
            this.destination = destination;
            this.eventSource = EventSource.client(destination);
            this.autoAcknowledge = sessionMode == Session.AUTO_ACKNOWLEDGE
                    || sessionMode == Session.DUPS_OK_ACKNOWLEDGE;
            this.transactionContext = sessionMode == Session.SESSION_TRANSACTED
                    ? new SessionTransactionContext(session, sessionLock, "consumer", true,
                    ActiveMQObservabilityConstants.TYPE_CLIENT) : null;
        }
    }

    public static Object init(BObject bConsumer, BString url, BMap<BString, Object> configurations) {
        Connection connection = null;
        Session session = null;
        try {
            ConsumerConfig config = new ConsumerConfig(configurations);
            ActiveMQConnectionFactory factory =
                    ConnectionFactoryUtils.createConnectionFactory(url.getValue(), config.connectionConfig());
            connection = factory.createConnection();
            ActiveMQConnectionObserver.connectionCreated(connection, ActiveMQObservabilityConstants.TYPE_CLIENT);
            connection.start();
            int sessionMode = getAcknowledgementMode(config.ackMode());
            session = connection.createSession(sessionMode);
            Destination destination = MessageMapper.toJmsDestination(session, config.destination());
            MessageConsumer consumer = config.messageSelector() != null
                    ? session.createConsumer(destination, config.messageSelector())
                    : session.createConsumer(destination);
            ConsumerState state = new ConsumerState(connection, session, consumer, destination, sessionMode);
            bConsumer.addNativeData(NATIVE_STATE, state);
            ActiveMQConnectionObserver.connectionStarted(connection, ActiveMQObservabilityConstants.TYPE_CLIENT);
            ActiveMQConnectionObserver.bufferStarted(connection, state.eventSource, consumer);
        } catch (Exception e) {
            SessionResourceUtils.cleanupOnInitFailure(connection, session);
            return createError(ACTIVEMQ_ERROR, "Failed to initialize consumer: " + e.getMessage(), e);
        }
        return null;
    }

    public static Object receive(Environment environment, BObject bConsumer, long timeoutMs, BTypedesc bTypedesc) {
        traceCall(environment, bConsumer);
        Object result = timeoutMs < 0
                ? createError(ACTIVEMQ_ERROR, "Invalid timeout: " + timeoutMs + " ms. The timeout must not be negative")
                : receiveFrom(environment, bConsumer, bTypedesc, state -> state.consumer.receive(timeoutMs));
        ActiveMQTracingUtil.traceResult(environment, result);
        return result;
    }

    public static Object receiveNoWait(Environment environment, BObject bConsumer, BTypedesc bTypedesc) {
        traceCall(environment, bConsumer);
        Object result = receiveFrom(environment, bConsumer, bTypedesc, state -> state.consumer.receiveNoWait());
        ActiveMQTracingUtil.traceResult(environment, result);
        return result;
    }

    @FunctionalInterface
    private interface BlockingReceive {
        Message run(ConsumerState state) throws JMSException;
    }

    private static Object receiveFrom(Environment environment, BObject bConsumer, BTypedesc bTypedesc,
                                      BlockingReceive blockingReceive) {
        ConsumerState state = (ConsumerState) bConsumer.getNativeData(NATIVE_STATE);
        BError notOpen = checkOpen(state);
        if (notOpen != null) {
            return notOpen;
        }
        if (state.transactionContext == null) {
            return doReceive(environment, state, bTypedesc, blockingReceive);
        }
        // Must run on the calling strand. Join before receiving, so that a later failure rolls the message back.
        if (TransactionResourceManager.getInstance().isInTransaction()) {
            BError joinError = state.transactionContext.joinCurrentTransaction(environment);
            return joinError != null ? joinError : doReceive(environment, state, bTypedesc, blockingReceive);
        }
        return state.transactionContext.receiveOutside(
                () -> doReceive(environment, state, bTypedesc, blockingReceive));
    }

    private static Object doReceive(Environment environment, ConsumerState state, BTypedesc bTypedesc,
                                    BlockingReceive blockingReceive) {
        Message jmsMsg = null;
        try {
            synchronized (state.sessionLock) {
                jmsMsg = blockingReceive.run(state);
                // Under the lock, so that an acknowledge or commit can't settle the message before it is tracked
                // and linked to this receive's span.
                if (jmsMsg != null && !state.autoAcknowledge) {
                    ActiveMQSettlementUtil.trackDelivery(state.session, state.consumer, state.eventSource, jmsMsg);
                }
                // Before binding: a message that can't be bound has still been taken from the broker.
                ActiveMQTracingUtil.traceReceive(environment, state.session, state.destination, jmsMsg,
                        state.autoAcknowledge);
            }
            if (jmsMsg == null) {
                return null;
            }
            ActiveMQMetricsUtil.recordReceived(state.connection, state.eventSource, jmsMsg, state.autoAcknowledge);
            BMap<BString, Object> bMsg = MessageMapper.toBallerinaMessage(jmsMsg, bTypedesc);
            bMsg.addNativeData(NATIVE_STATE, state);
            bMsg.addNativeData(MessageMapper.NATIVE_SESSION, state.session);
            return bMsg;
        } catch (JMSException e) {
            boolean closed;
            synchronized (state) {
                closed = state.closed;
            }
            if (closed) {
                if (jmsMsg == null) {
                    // A receive that close interrupts returns (), like one that finds no message.
                    ActiveMQTracingUtil.traceReceive(environment, state.session, state.destination, null,
                            state.autoAcknowledge);
                }
                return null;
            }
            return createError(ACTIVEMQ_ERROR, "Failed to receive message: " + e.getMessage(), e);
        } catch (ActiveMQDatabindingException e) {
            DataBindingLog.print(jmsMsg, state.autoAcknowledge
                    ? "is lost, since the consumer's acknowledgement mode had already acknowledged it"
                    : "isn't settled. Recover or roll back the consumer to have it redelivered, and dead-lettered once "
                    + "its redeliveries run out", e);
            return createError(ACTIVEMQ_ERROR, e.getMessage(), e);
        }
    }

    /**
     * Acknowledges a message. Inside a transaction, the consumer joins it and the commit acknowledges.
     *
     * @param environment the environment of the call
     * @param bConsumer   the Ballerina consumer object
     * @param message     the Ballerina message record to acknowledge
     * @return null on success, BError on failure
     */
    public static Object acknowledge(Environment environment, BObject bConsumer, BMap<BString, Object> message) {
        traceCall(environment, bConsumer);
        Object result = acknowledgeMessage(environment, bConsumer, message);
        ActiveMQTracingUtil.traceResult(environment, result);
        return result;
    }

    private static Object acknowledgeMessage(Environment environment, BObject bConsumer,
                                             BMap<BString, Object> message) {
        Object nativeMessage = message.getNativeData(MessageMapper.NATIVE_MESSAGE);
        if (!(nativeMessage instanceof Message jmsMsg)) {
            // A record no consumer received has nothing to settle, inside a transaction block or not.
            return null;
        }
        // Must run on the calling strand.
        if (TransactionResourceManager.getInstance().isInTransaction()) {
            return joinTransaction(environment, bConsumer, message);
        }
        if (isPulled(message)) {
            return acknowledgePulled(environment, message);
        }
        // Received by a listener service.
        Session receivingSession = message.getNativeData(MessageMapper.NATIVE_SESSION) instanceof Session session
                ? session : null;
        return doAcknowledge(environment, receivingSession, jmsMsg);
    }

    /**
     * Whether a message was received by a {@code MessageConsumer}.
     *
     * @param message the Ballerina message record
     * @return true if a pull consumer received it
     */
    public static boolean isPulled(BMap<BString, Object> message) {
        return message.getNativeData(NATIVE_STATE) instanceof ConsumerState;
    }

    /**
     * Acknowledges a message a {@code MessageConsumer} received, under that consumer's session lock, whichever
     * object the acknowledge is called on: a receive running at the same time is then never settled with it.
     *
     * @param environment the environment of the call
     * @param message     a message for which {@link #isPulled} is true
     * @return null on success, BError on failure
     */
    public static Object acknowledgePulled(Environment environment, BMap<BString, Object> message) {
        ConsumerState state = (ConsumerState) message.getNativeData(NATIVE_STATE);
        Message jmsMsg = (Message) message.getNativeData(MessageMapper.NATIVE_MESSAGE);
        synchronized (state.sessionLock) {
            return doAcknowledge(environment, state.session, jmsMsg);
        }
    }

    // The session is the one that received the message, whose messages the acknowledge settles; null if unknown.
    private static Object doAcknowledge(Environment environment, Session session, Message jmsMsg) {
        try {
            jmsMsg.acknowledge();
        } catch (JMSException e) {
            if (session != null) {
                ActiveMQSettlementUtil.settleAcknowledge(environment, session, true);
            }
            return createError(ACTIVEMQ_ERROR, "Failed to acknowledge message: " + e.getMessage(), e);
        }
        if (session != null) {
            ActiveMQSettlementUtil.settleAcknowledge(environment, session, false);
        }
        return null;
    }

    public static Object commit(Environment environment, BObject bConsumer) {
        traceCall(environment, bConsumer);
        Object result = settleExplicitly(bConsumer, "commit", "commit", SessionTransactionContext::commitSession,
                failed -> ActiveMQSettlementUtil.settleCommit(environment, sessionOf(bConsumer), failed));
        ActiveMQTracingUtil.traceResult(environment, result);
        return result;
    }

    public static Object rollback(Environment environment, BObject bConsumer) {
        traceCall(environment, bConsumer);
        Object result = settleExplicitly(bConsumer, "rollback", "roll back",
                SessionTransactionContext::rollbackSession,
                failed -> {
                    // A failed rollback hasn't handed the messages back: they are settled once it, or the session's
                    // close, does.
                    if (!failed) {
                        ActiveMQSettlementUtil.settleRollback(environment, sessionOf(bConsumer));
                    }
                });
        ActiveMQTracingUtil.traceResult(environment, result);
        return result;
    }

    /**
     * Hands back every message the consumer has received and not acknowledged, in client acknowledge mode. ActiveMQ
     * redelivers them under the redelivery policy, and dead-letters them once its limit is used.
     *
     * @param environment the environment of the call
     * @param bConsumer   the Ballerina consumer object
     * @return null on success, BError on failure
     */
    public static Object recover(Environment environment, BObject bConsumer) {
        traceCall(environment, bConsumer);
        Object result = execute(bConsumer, "recover session", state -> {
            // ActiveMQ accepts the call in the auto modes too, where there is nothing left to hand back.
            if (state.session.getAcknowledgeMode() != Session.CLIENT_ACKNOWLEDGE) {
                throw new JMSException(
                        "'recover' is only valid when the consumer is configured with ackMode: CLIENT_ACKNOWLEDGE");
            }
            state.session.recover();
            // A recover hands messages back, or dead-letters them, as a rollback does.
            ActiveMQSettlementUtil.settleRollback(environment, state.session);
            return null;
        });
        ActiveMQTracingUtil.traceResult(environment, result);
        return result;
    }

    public static Object close(Environment environment, BObject bConsumer) {
        traceCall(environment, bConsumer);
        ConsumerState state = (ConsumerState) bConsumer.getNativeData(NATIVE_STATE);
        if (state == null) {
            return null;
        }
        Object result = SessionResourceUtils.close(state, state.connection, () -> state.closed,
                () -> state.closed = true, "consumer");
        // A closed connection hands back what the session hadn't settled. ActiveMQ marks it closed even when the
        // close fails.
        if (ActiveMQConnectionObserver.isClosed(state.connection)) {
            ActiveMQSettlementUtil.releaseUnsettled(state.session);
            ActiveMQConnectionObserver.connectionClosed(state.connection);
        }
        ActiveMQTracingUtil.traceResult(environment, result);
        return result;
    }

    @FunctionalInterface
    private interface JmsAction {
        Object run(ConsumerState state) throws JMSException;
    }

    private static Object execute(BObject bConsumer, String operation, JmsAction action) {
        ConsumerState state = (ConsumerState) bConsumer.getNativeData(NATIVE_STATE);
        if (state == null) {
            return createError(ACTIVEMQ_ERROR, "ActiveMQ consumer is not initialized");
        }
        return SessionResourceUtils.execute(state, state.sessionLock, () -> state.closed, "consumer", operation,
                () -> action.run(state));
    }

    /** Joins the caller's transaction, or returns an error if the consumer can't. */
    private static Object joinTransaction(Environment environment, BObject bConsumer,
                                          BMap<BString, Object> message) {
        ConsumerState state = (ConsumerState) bConsumer.getNativeData(NATIVE_STATE);
        BError notOpen = checkOpen(state);
        if (notOpen != null) {
            return notOpen;
        }
        if (state.transactionContext == null) {
            return createError(ACTIVEMQ_ERROR, "Cannot acknowledge inside a transaction block: the consumer isn't "
                    + "transacted. Create the consumer with `ackMode: SESSION_TRANSACTED` to acknowledge in a "
                    + "transaction.");
        }
        if (message.getNativeData(NATIVE_STATE) != state) {
            return createError(ACTIVEMQ_ERROR, "Cannot acknowledge a message that was received by another consumer. "
                    + "Acknowledge it with the consumer that received it.");
        }
        return state.transactionContext.joinCurrentTransaction(environment);
    }

    // traceSettled is told whether the settlement failed, once the session has run it.
    private static Object settleExplicitly(BObject bConsumer, String method, String operation,
                                           SessionTransactionContext.Settlement settlement,
                                           Consumer<Boolean> traceSettled) {
        ConsumerState state = (ConsumerState) bConsumer.getNativeData(NATIVE_STATE);
        if (state == null || state.transactionContext == null) {
            return execute(bConsumer, method + " transaction", consumerState -> {
                throw new JMSException("'" + method
                        + "' is only valid when the consumer is configured with ackMode: SESSION_TRANSACTED");
            });
        }
        return state.transactionContext.settleExplicitly(operation,
                () -> execute(bConsumer, method + " transaction", consumerState -> {
                    try {
                        settlement.run(consumerState.transactionContext);
                    } catch (JMSException e) {
                        traceSettled.accept(true);
                        throw e;
                    }
                    traceSettled.accept(false);
                    return null;
                }));
    }

    private static Session sessionOf(BObject bConsumer) {
        return bConsumer.getNativeData(NATIVE_STATE) instanceof ConsumerState state ? state.session : null;
    }

    private static void traceCall(Environment environment, BObject bConsumer) {
        if (bConsumer.getNativeData(NATIVE_STATE) instanceof ConsumerState state) {
            ActiveMQTracingUtil.traceClientCall(environment, state.connection, state.destination);
        }
    }

    private static BError checkOpen(ConsumerState state) {
        if (state == null) {
            return createError(ACTIVEMQ_ERROR, "ActiveMQ consumer is not initialized");
        }
        synchronized (state) {
            return state.closed ? createError(ACTIVEMQ_ERROR, "ActiveMQ consumer is already closed") : null;
        }
    }
}
