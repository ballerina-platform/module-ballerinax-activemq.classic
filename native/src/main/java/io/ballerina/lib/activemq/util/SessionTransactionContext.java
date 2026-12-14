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

package io.ballerina.lib.activemq.util;

import io.ballerina.lib.activemq.observability.ActiveMQSettlementUtil;
import io.ballerina.lib.activemq.observability.ActiveMQTransactionTrace;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.transactions.TransactionResourceManager;
import jakarta.jms.Destination;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.Session;

import java.io.PrintStream;
import java.util.List;
import java.util.function.Supplier;

import static io.ballerina.lib.activemq.util.ActiveMQConstants.ACTIVEMQ_ERROR;
import static io.ballerina.lib.activemq.util.CommonUtils.createError;

/**
 * Lets a transacted JMS session join a Ballerina {@code transaction} block. The block settles it.
 *
 * @since 0.1.0
 */
public final class SessionTransactionContext {

    private static final PrintStream ERR_OUT = System.err;

    private final Session session;
    private final Object sessionLock;
    private final String resourceName;
    private final boolean receives;
    private final ActiveMQTransactionTrace trace;
    // The transaction using the session, or null. Guarded by this.
    private String activeTransactionId;
    // Whether the transaction using the session must roll back. Guarded by this.
    private boolean rollbackOnly = false;
    // Calls using the session outside a transaction. Guarded by this.
    private int outsideCalls = 0;

    /** A commit or rollback of the session. */
    @FunctionalInterface
    public interface Settlement {
        void run(SessionTransactionContext transactionContext) throws JMSException;
    }

    /**
     * @param session      the transacted JMS session
     * @param sessionLock  the lock that guards the session
     * @param resourceName the name used in error messages, e.g. {@code "producer"}
     * @param receives     whether the session receives messages
     * @param type         the session's observability type: {@code client} or {@code listener}
     */
    public SessionTransactionContext(Session session, Object sessionLock, String resourceName, boolean receives,
                                     String type) {
        this.session = session;
        this.sessionLock = sessionLock;
        this.resourceName = resourceName;
        this.receives = receives;
        this.trace = new ActiveMQTransactionTrace(type, receives);
    }

    /**
     * Joins the caller's transaction. Must be called on the calling strand.
     *
     * @param environment the environment of the call that uses the session in the transaction
     * @return an error if the session is in use elsewhere, or null
     */
    public synchronized BError joinCurrentTransaction(Environment environment) {
        String transactionId = TransactionBlock.currentTransactionId();
        if (transactionId.equals(activeTransactionId)) {
            trace.record(environment, List.of());
            return null;
        }
        if (activeTransactionId != null) {
            return createError(ACTIVEMQ_ERROR, "The " + resourceName + " is already part of another "
                    + "transaction. Use a separate " + resourceName + " for each transaction that runs at the "
                    + "same time.");
        }
        if (outsideCalls > 0) {
            return createError(ACTIVEMQ_ERROR, "The " + resourceName + " is being used outside the transaction at "
                    + "the same time. Use a separate " + resourceName + " for the transaction.");
        }
        TransactionBlock.joinCurrent(this);
        activeTransactionId = transactionId;
        trace.record(environment, List.of());
        return null;
    }

    /**
     * Records a send in the transaction, which publishes its message when it commits.
     *
     * @param environment the environment of the send
     * @param destination the destination of the send
     * @param message     the sent message
     */
    public void recordSend(Environment environment, Destination destination, Message message) {
        trace.recordSend(environment, destination, message);
    }

    // Captures what the block's commit or rollback settles: call it just before that commit or rollback.
    void captureSettlement() {
        trace.captureSettlement(session);
    }

    // Traces the end of the session's part in its transaction block.
    void finishTrace(boolean commitRequested, ActiveMQTransactionTrace.Outcome outcome, BError failure) {
        trace.finish(session, commitRequested, outcome, failure);
    }

    /**
     * Runs an explicit commit or rollback. Must be called on the calling strand.
     *
     * @param operation  {@code "commit"} or {@code "roll back"}, used in the error message
     * @param settlement the commit or rollback
     * @return the result, or an error inside a transaction or while one is using the session
     */
    public Object settleExplicitly(String operation, Supplier<Object> settlement) {
        BError notAllowed = beginExplicitSettlement(operation);
        return notAllowed != null ? notAllowed : runOutsideCall(settlement);
    }

    /**
     * Runs a receive outside a transaction.
     *
     * @param receive the receive
     * @return the result, or an error while a transaction is using the session
     */
    public Object receiveOutside(Supplier<Object> receive) {
        BError notAllowed = beginOutsideReceive();
        return notAllowed != null ? notAllowed : runOutsideCall(receive);
    }

    private synchronized BError beginExplicitSettlement(String operation) {
        if (activeTransactionId != null || TransactionResourceManager.getInstance().isInTransaction()) {
            return createError(ACTIVEMQ_ERROR, "Cannot " + operation + " explicitly inside a transaction block or "
                    + "while the " + resourceName + " is part of one. The block's commit or rollback settles it.");
        }
        outsideCalls++;
        return null;
    }

    private synchronized BError beginOutsideReceive() {
        if (activeTransactionId != null) {
            return createError(ACTIVEMQ_ERROR, "Cannot receive outside a transaction while the " + resourceName
                    + " is part of one. Use a separate " + resourceName + ".");
        }
        outsideCalls++;
        return null;
    }

    private Object runOutsideCall(Supplier<Object> call) {
        try {
            return call.get();
        } finally {
            endOutsideCall();
        }
    }

    private synchronized void endOutsideCall() {
        outsideCalls--;
    }

    /**
     * Rolls back the session. If a transaction is using it, that transaction can then only roll back.
     *
     * @return true if the session was rolled back now, false if the transaction will roll it back
     * @throws JMSException if the rollback fails
     */
    public boolean rollbackUnsettled() throws JMSException {
        synchronized (this) {
            if (activeTransactionId != null) {
                rollbackOnly = true;
                return false;
            }
            outsideCalls++;
        }
        try {
            rollbackSession();
            return true;
        } finally {
            endOutsideCall();
        }
    }

    /**
     * Commits the session for its transaction block. For a session that receives, the rollback-only check and the
     * commit are atomic with {@link #rollbackUnsettled()}, so a delivery that fails meanwhile is never committed.
     * A session that only sends can't become rollback-only, and doesn't take this lock: a send holds the session
     * lock while it joins a transaction, so the opposite order could deadlock.
     *
     * @throws JMSException if the commit fails; a {@link RolledBackInsteadException} if the session can only roll
     *                      back, in which case it's rolled back
     */
    void commitInBlock() throws JMSException {
        if (!receives) {
            commitSession();
            return;
        }
        synchronized (this) {
            if (rollbackOnly) {
                JMSException rollbackFailure = null;
                try {
                    rollbackSession();
                } catch (JMSException e) {
                    rollbackFailure = e;
                }
                throw new RolledBackInsteadException(rollbackFailure);
            }
            commitSession();
        }
    }

    /**
     * Thrown by {@link #commitInBlock()} when the session could only roll back, so that the block fails while its
     * messages are reported as rolled back (or as a failed rollback), not as a failed commit.
     */
    static final class RolledBackInsteadException extends JMSException {
        private static final long serialVersionUID = 1L;
        private final boolean rollbackFailed;

        RolledBackInsteadException(JMSException rollbackFailure) {
            super("onMessage failed while the transaction was using its session"
                    + (rollbackFailure == null ? "" : ", and rolling it back failed: " + rollbackFailure.getMessage()));
            this.rollbackFailed = rollbackFailure != null;
            if (rollbackFailure != null) {
                setLinkedException(rollbackFailure);
            }
        }

        boolean rollbackFailed() {
            return rollbackFailed;
        }
    }

    /**
     * Commits the session.
     *
     * @throws JMSException if the commit fails
     */
    public void commitSession() throws JMSException {
        synchronized (sessionLock) {
            session.commit();
        }
    }

    /**
     * Rolls back the session.
     *
     * @throws JMSException if the rollback fails
     */
    public void rollbackSession() throws JMSException {
        synchronized (sessionLock) {
            session.rollback();
        }
    }

    boolean receives() {
        return receives;
    }

    synchronized boolean isRollbackOnly() {
        return rollbackOnly;
    }

    /**
     * Lets the session join another transaction. If a delivery failed after the session was settled, rolls back what
     * the session has received since, so the next commit doesn't acknowledge it.
     */
    synchronized void leaveTransaction() {
        boolean failedAfterSettling = rollbackOnly;
        activeTransactionId = null;
        rollbackOnly = false;
        if (failedAfterSettling) {
            // finishTrace settled what the block received; what the session received since is handed back here.
            ActiveMQSettlementUtil.SettlementScope scope = ActiveMQSettlementUtil.scope(session);
            try {
                rollbackSession();
                ActiveMQSettlementUtil.settleSessionRollback(session, scope);
            } catch (JMSException e) {
                // The session still holds the messages, and its close releases them.
                ERR_OUT.println("Failed to roll back the session after a processing failure: " + e.getMessage());
            }
        }
    }
}
