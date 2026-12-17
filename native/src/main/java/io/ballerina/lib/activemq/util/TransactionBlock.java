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

import io.ballerina.lib.activemq.observability.ActiveMQTransactionTrace.Outcome;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.transactions.BallerinaTransactionContext;
import io.ballerina.runtime.transactions.TransactionLocalContext;
import io.ballerina.runtime.transactions.TransactionResourceManager;
import jakarta.jms.JMSException;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;

import javax.transaction.xa.XAResource;

import static io.ballerina.lib.activemq.util.ActiveMQConstants.ACTIVEMQ_ERROR;
import static io.ballerina.lib.activemq.util.CommonUtils.createError;

/**
 * The JMS sessions that joined a Ballerina {@code transaction} block. Sessions that only send commit first, so a
 * failed send rolls back the received messages. One session's failure doesn't affect the others.
 *
 * @since 0.1.0
 */
final class TransactionBlock implements BallerinaTransactionContext {

    private static final String PARTICIPANT_ID = "ballerinax/activemq.classic";
    private static final PrintStream ERR_OUT = System.err;
    private static final Object REGISTRATION_LOCK = new Object();

    private final String transactionId;
    // Guarded by this.
    private final List<SessionTransactionContext> senders = new ArrayList<>();
    private final List<SessionTransactionContext> receivers = new ArrayList<>();
    private boolean ended = false;

    private TransactionBlock(String transactionId) {
        this.transactionId = transactionId;
    }

    static String currentTransactionId() {
        TransactionLocalContext localContext =
                TransactionResourceManager.getInstance().getCurrentTransactionContext();
        return localContext.getGlobalTransactionId() + ":" + localContext.getCurrentTransactionBlockId();
    }

    /** Adds a session to the caller's transaction. Must be called on the calling strand. */
    static void joinCurrent(SessionTransactionContext sessionContext) {
        TransactionResourceManager manager = TransactionResourceManager.getInstance();
        TransactionLocalContext localContext = manager.getCurrentTransactionContext();
        String transactionId = currentTransactionId();
        // Strands of one transaction can join at the same time.
        synchronized (REGISTRATION_LOCK) {
            if (localContext.getTransactionContext(PARTICIPANT_ID) instanceof TransactionBlock current
                    && current.add(sessionContext, transactionId)) {
                return;
            }
            TransactionBlock block = new TransactionBlock(transactionId);
            block.add(sessionContext, transactionId);
            localContext.registerTransactionContext(PARTICIPANT_ID, block);
            manager.register(localContext.getGlobalTransactionId(), localContext.getCurrentTransactionBlockId(),
                    block);
        }
    }

    private synchronized boolean add(SessionTransactionContext sessionContext, String currentTransactionId) {
        if (ended || !transactionId.equals(currentTransactionId)) {
            return false;
        }
        (sessionContext.receives() ? receivers : senders).add(sessionContext);
        return true;
    }

    /** Ends the block and returns its sessions, senders first. Empty if already ended. */
    private synchronized List<SessionTransactionContext> end() {
        List<SessionTransactionContext> sessions = new ArrayList<>(senders);
        sessions.addAll(receivers);
        senders.clear();
        receivers.clear();
        ended = true;
        return sessions;
    }

    /** Commits the sessions, senders first. If one fails or can only roll back, the rest are rolled back. */
    @Override
    public void commit() {
        BError failure = null;
        List<SessionTransactionContext> sessions = end();
        if (sessions.stream().anyMatch(SessionTransactionContext::isRollbackOnly)) {
            failure = createError(ACTIVEMQ_ERROR, "Failed to commit the transaction: onMessage failed while the "
                    + "transaction was using its session");
        }
        for (SessionTransactionContext sessionContext : sessions) {
            Outcome outcome = Outcome.ROLLED_BACK;
            // What the commit or rollback settles: a message the session receives during it is left for later.
            sessionContext.captureSettlement();
            try {
                if (failure == null) {
                    sessionContext.commitInBlock();
                    outcome = Outcome.COMMITTED;
                } else if (rollbackSession(sessionContext) != null) {
                    outcome = Outcome.ROLLBACK_FAILED;
                }
            } catch (SessionTransactionContext.RolledBackInsteadException e) {
                // The block fails, but the session was rolled back rather than failing to commit.
                failure = createError(ACTIVEMQ_ERROR, "Failed to commit the transaction: " + e.getMessage(), e);
                outcome = e.rollbackFailed() ? Outcome.ROLLBACK_FAILED : Outcome.ROLLED_BACK;
            } catch (JMSException | RuntimeException e) {
                failure = createError(ACTIVEMQ_ERROR, "Failed to commit the transaction: " + e.getMessage(), e);
                outcome = Outcome.COMMIT_FAILED;
            } finally {
                sessionContext.finishTrace(true, outcome, failure);
                sessionContext.leaveTransaction();
            }
        }
        if (failure != null) {
            // Newer runtimes report a failed commit to the user only as "hazard", without this cause.
            ERR_OUT.println(failure.getMessage());
            throw failure;
        }
    }

    /** Rolls back every session. A failure is only logged, so that the others still roll back. */
    @Override
    public void rollback() {
        for (SessionTransactionContext sessionContext : end()) {
            BError rollbackFailure = null;
            sessionContext.captureSettlement();
            try {
                rollbackFailure = rollbackSession(sessionContext);
            } finally {
                sessionContext.finishTrace(false,
                        rollbackFailure == null ? Outcome.ROLLED_BACK : Outcome.ROLLBACK_FAILED, rollbackFailure);
                sessionContext.leaveTransaction();
            }
        }
    }

    // Returns the failure, or null.
    private static BError rollbackSession(SessionTransactionContext sessionContext) {
        try {
            sessionContext.rollbackSession();
            return null;
        } catch (JMSException | RuntimeException e) {
            ERR_OUT.println("Failed to roll back the transaction: " + e.getMessage());
            return createError(ACTIVEMQ_ERROR, "Failed to roll back the transaction: " + e.getMessage(), e);
        }
    }

    @Override
    public void close() {
        // commit() and rollback() release the sessions.
    }

    @Override
    public XAResource getXAResource() {
        return null;
    }
}
