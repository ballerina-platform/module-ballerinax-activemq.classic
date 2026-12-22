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

import io.ballerina.lib.activemq.observability.ActiveMQSettlementUtil;
import io.ballerina.lib.activemq.observability.ActiveMQTracingUtil;
import io.ballerina.lib.activemq.util.MessageMapper;
import io.ballerina.lib.activemq.util.SessionTransactionContext;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.transactions.TransactionResourceManager;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.Session;

import java.util.Objects;
import java.util.function.Consumer;

import static io.ballerina.lib.activemq.util.ActiveMQConstants.ACTIVEMQ_ERROR;
import static io.ballerina.lib.activemq.util.CommonUtils.createError;

/**
 * Native implementation of the Ballerina ActiveMQ Caller. Provides operations for message
 * acknowledgement and transaction management (commit/rollback).
 *
 * @since 0.1.0
 */
public class Caller {
    static final String NATIVE_TRANSACTION_CONTEXT = "native.transaction.context";
    static final String NATIVE_CONNECTION = "native.connection";
    static final String NATIVE_DESTINATION_NAME = "native.destination.name";
    static final String NATIVE_SESSION = "native.session";

    private Caller() {
    }

    /**
     * Commits the JMS session. Not allowed inside a Ballerina transaction, or while one is using it.
     *
     * @param environment  the environment of the call
     * @param caller       the Ballerina caller object
     * @return null on success, BError on failure
     */
    public static Object commit(Environment environment, BObject caller) {
        traceCall(environment, caller);
        Object result = settleExplicitly(caller, "commit", "Error while committing the transaction: ",
                SessionTransactionContext::commitSession,
                failed -> ActiveMQSettlementUtil.settleCommit(environment, sessionOf(caller), failed));
        ActiveMQTracingUtil.traceResult(environment, result);
        return result;
    }

    /**
     * Rolls back the JMS session. Not allowed inside a Ballerina transaction, or while one is using it.
     *
     * @param environment  the environment of the call
     * @param caller       the Ballerina caller object
     * @return null on success, BError on failure
     */
    public static Object rollback(Environment environment, BObject caller) {
        traceCall(environment, caller);
        Object result = settleExplicitly(caller, "roll back", "Error while rolling back the transaction: ",
                SessionTransactionContext::rollbackSession,
                failed -> {
                    // A failed rollback hasn't handed the messages back: they are settled once it, or the session's
                    // close, does.
                    if (!failed) {
                        ActiveMQSettlementUtil.settleRollback(environment, sessionOf(caller));
                    }
                });
        ActiveMQTracingUtil.traceResult(environment, result);
        return result;
    }

    /**
     * Acknowledges a message. Inside a transaction, the session joins it and the commit acknowledges.
     *
     * @param environment  the environment of the call
     * @param caller       the Ballerina caller object
     * @param message      the Ballerina message record
     * @return null on success, BError on failure
     */
    public static Object acknowledge(Environment environment, BObject caller, BMap<BString, Object> message) {
        traceCall(environment, caller);
        Object result = doAcknowledge(environment, caller, message);
        ActiveMQTracingUtil.traceResult(environment, result);
        return result;
    }

    private static Object doAcknowledge(Environment environment, BObject caller, BMap<BString, Object> message) {
        Object nativeMessage = message.getNativeData(MessageMapper.NATIVE_MESSAGE);
        if (Objects.isNull(nativeMessage)) {
            // A record no consumer received has nothing to settle, inside a transaction block or not.
            return null;
        }
        // Must run on the calling strand.
        if (TransactionResourceManager.getInstance().isInTransaction()) {
            SessionTransactionContext transactionContext =
                    (SessionTransactionContext) caller.getNativeData(NATIVE_TRANSACTION_CONTEXT);
            if (transactionContext == null) {
                return createError(ACTIVEMQ_ERROR, "Cannot acknowledge inside a transaction block: the service's "
                        + "session isn't transacted. Use `sessionAckMode: SESSION_TRANSACTED` to acknowledge in "
                        + "a transaction.");
            }
            if (message.getNativeData(NATIVE_TRANSACTION_CONTEXT) != transactionContext) {
                return createError(ACTIVEMQ_ERROR, "Cannot acknowledge a message that another service or consumer "
                        + "received.");
            }
            return transactionContext.joinCurrentTransaction(environment);
        }
        if (io.ballerina.lib.activemq.consumer.Actions.isPulled(message)) {
            // A MessageConsumer received it: acknowledged under that consumer's session lock, as its own
            // acknowledge is.
            return io.ballerina.lib.activemq.consumer.Actions.acknowledgePulled(environment, message);
        }
        // The acknowledge settles the messages of the session that received the message, which may not be this
        // service's.
        Session receivingSession = message.getNativeData(MessageMapper.NATIVE_SESSION) instanceof Session session
                ? session : null;
        // Captured first: a message the session receives while the acknowledge runs may not be covered by it.
        ActiveMQSettlementUtil.SettlementScope scope = ActiveMQSettlementUtil.scope(receivingSession);
        try {
            ((Message) nativeMessage).acknowledge();
            ActiveMQSettlementUtil.settleAcknowledge(environment, receivingSession, scope, false);
        } catch (JMSException exception) {
            ActiveMQSettlementUtil.settleAcknowledge(environment, receivingSession, scope, true);
            return createError(ACTIVEMQ_ERROR,
                    String.format("Error occurred while sending acknowledgement for the message: %s",
                            exception.getMessage()), exception);
        }
        return null;
    }

    private static void traceCall(Environment environment, BObject caller) {
        if (caller.getNativeData(NATIVE_CONNECTION) instanceof Connection connection) {
            ActiveMQTracingUtil.traceCallerCall(environment, connection,
                    (String) caller.getNativeData(NATIVE_DESTINATION_NAME));
        }
    }

    private static Session sessionOf(BObject caller) {
        return (Session) caller.getNativeData(NATIVE_SESSION);
    }

    // traceSettled is told whether the settlement failed, once the session has run it.
    private static Object settleExplicitly(BObject caller, String operation, String errorPrefix,
                                           SessionTransactionContext.Settlement settlement,
                                           Consumer<Boolean> traceSettled) {
        SessionTransactionContext transactionContext =
                (SessionTransactionContext) caller.getNativeData(NATIVE_TRANSACTION_CONTEXT);
        if (transactionContext == null) {
            return createError(ACTIVEMQ_ERROR, errorPrefix + "Not a transacted session");
        }
        return transactionContext.settleExplicitly(operation, () -> {
            try {
                settlement.run(transactionContext);
            } catch (JMSException exception) {
                traceSettled.accept(true);
                return createError(ACTIVEMQ_ERROR, errorPrefix + exception.getMessage(), exception);
            }
            traceSettled.accept(false);
            return null;
        });
    }
}
