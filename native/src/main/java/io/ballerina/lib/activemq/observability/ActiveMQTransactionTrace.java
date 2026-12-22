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
import io.ballerina.lib.activemq.observability.ActiveMQSettlementUtil.SettlementScope;
import io.ballerina.lib.activemq.util.ModuleUtils;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.Module;
import io.ballerina.runtime.api.values.BError;
import io.ballerina.runtime.observability.ObservabilityConstants;
import io.ballerina.runtime.observability.ObserveUtils;
import io.ballerina.runtime.observability.ObserverContext;
import io.ballerina.runtime.observability.tracer.BSpan;
import io.opentelemetry.api.trace.StatusCode;
import jakarta.jms.Connection;
import jakarta.jms.Destination;
import jakarta.jms.Message;
import jakarta.jms.Session;
import org.apache.activemq.ActiveMQSession;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Traces a session's part in a Ballerina transaction block. The runtime has no span for the block's commit or
 * rollback, which the transaction manager runs, so the connector starts one: a child of the span the block runs in,
 * linked to the block's sends, or to the messages it settles. A session is in one transaction at a time.
 *
 * @since 0.1.0
 */
public final class ActiveMQTransactionTrace {

    private static final Logger LOGGER = Logger.getLogger(ActiveMQTransactionTrace.class.getName());

    /** How a block ended for a session. */
    public enum Outcome {
        /** The session committed. */
        COMMITTED,
        /** The session's commit failed, which hands its messages back. */
        COMMIT_FAILED,
        /** The session was rolled back. */
        ROLLED_BACK,
        /** The session's rollback failed. Its messages are settled when it closes. */
        ROLLBACK_FAILED
    }

    private final String type;
    private final boolean receives;
    private final List<ActiveMQSpanLink> sendLinks = new ArrayList<>();
    // The block's sends by destination, {count, bytes}, counted as published when it commits.
    private final Map<EventSource, long[]> pendingSends = new HashMap<>();
    // The block's sends, for the span's batch size; all of them, not just the ones linked.
    private int traceSendCount = 0;
    private boolean started = false;
    private BSpan parentSpan = null;
    private String serviceName = null;
    // The received messages the block's commit or rollback settles, captured before it; null if not captured.
    private SettlementScope settlementScope = null;

    /**
     * @param type     {@code client} or {@code listener}
     * @param receives whether the session receives messages; otherwise it sends them
     */
    public ActiveMQTransactionTrace(String type, boolean receives) {
        this.type = type;
        this.receives = receives;
    }

    /**
     * Records an operation of the block: the first one gives the span the block runs in.
     *
     * @param environment the environment of the operation
     * @param links       links to the operation's span, such as a send's
     */
    public synchronized void record(Environment environment, List<ActiveMQSpanLink> links) {
        if (!ObserveUtils.isTracingEnabled()) {
            return;
        }
        try {
            if (!started) {
                started = true;
                ObserverContext observerContext = ObserveUtils.getObserverContextOfCurrentFrame(environment);
                ObserverContext parent = observerContext == null ? null : observerContext.getParent();
                parentSpan = parent == null ? null : parent.getSpan();
                serviceName = parent != null ? parent.getServiceName()
                        : observerContext != null ? observerContext.getServiceName() : null;
            }
            for (ActiveMQSpanLink link : links) {
                if (sendLinks.size() < ActiveMQObservabilityConstants.MAX_SPAN_LINKS) {
                    sendLinks.add(link);
                }
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to trace an operation of an ActiveMQ transaction", t);
        }
    }

    /**
     * Records a send of the block. Its message is published when the block commits.
     *
     * @param environment the environment of the send
     * @param destination the destination of the send
     * @param message     the sent message
     */
    public synchronized void recordSend(Environment environment, Destination destination, Message message) {
        record(environment, ActiveMQTracingUtil.sendLinks(environment, destination, message));
        if (ObserveUtils.isTracingEnabled()) {
            traceSendCount++;
        }
        if (!ObserveUtils.isMetricsEnabled()) {
            return;
        }
        try {
            long[] sends = pendingSends.computeIfAbsent(EventSource.producer(destination), source -> new long[2]);
            sends[0]++;
            sends[1] += Math.max(ActiveMQObservabilityUtil.bodySize(message), 0);
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to count a send of an ActiveMQ transaction", t);
        }
    }

    /**
     * Captures the received messages the block's commit or rollback settles. Call it just before that commit or
     * rollback: a message the session receives after it is left for the session's next settlement.
     *
     * @param session the session about to be committed or rolled back
     */
    public synchronized void captureSettlement(Session session) {
        if (!receives) {
            return;
        }
        try {
            settlementScope = ActiveMQSettlementUtil.scope(session);
        } catch (Throwable t) {
            // Without a scope the end of the block settles everything the session tracks, as before.
            LOGGER.log(Level.FINE, "Failed to capture what an ActiveMQ transaction settles", t);
        }
    }

    /**
     * Ends the session's part in the block: counts its sends as published when the block commits, settles the
     * messages it received and, when an operation was traced, traces the commit or rollback.
     *
     * @param session         the session
     * @param commitRequested whether the block was committed; otherwise it was rolled back
     * @param outcome         what happened to the session
     * @param failure         the error the block's commit returns, or null
     */
    public synchronized void finish(Session session, boolean commitRequested, Outcome outcome, BError failure) {
        try {
            if (commitRequested) {
                // A rolled back block's messages are discarded, never published.
                Connection connection = ActiveMQSettlementUtil.connectionOf(session);
                BError publishError = outcome == Outcome.COMMITTED ? null : failure;
                pendingSends.forEach((source, sends) ->
                        ActiveMQMetricsUtil.recordPublished(connection, source, sends[0], sends[1], publishError));
            }
            SettledBatch settled = receives ? ActiveMQSettlementUtil.settleBlock(session, outcome, settlementScope)
                    : SettledBatch.EMPTY;
            if (started && ObserveUtils.isTracingEnabled()) {
                traceEnd(session, commitRequested, outcome, failure, settled);
            }
        } catch (Throwable t) {
            LOGGER.log(Level.FINE, "Failed to trace the end of an ActiveMQ transaction", t);
        } finally {
            pendingSends.clear();
            sendLinks.clear();
            traceSendCount = 0;
            started = false;
            parentSpan = null;
            serviceName = null;
            settlementScope = null;
        }
    }

    private void traceEnd(Session session, boolean commitRequested, Outcome outcome, BError failure,
                          SettledBatch batch) {
        String action = commitRequested ? ActiveMQObservabilityConstants.ACTION_COMMIT
                : ActiveMQObservabilityConstants.ACTION_ROLLBACK;
        String service = serviceName != null ? serviceName : ActiveMQObservabilityConstants.MODULE_ACTIVEMQ;
        BSpan span = parentSpan != null ? BSpan.start(parentSpan, service, operationName(action), true)
                : BSpan.start(service, operationName(action), true);
        // The span is always ended, even if tagging or linking it fails.
        try {
            Map<String, String> tags = session instanceof ActiveMQSession activeMQSession
                    ? ActiveMQObservabilityUtil.standardTags(activeMQSession.getConnection(), type) : new HashMap<>();
            // A block can use several destinations.
            tags.put(ActiveMQObservabilityConstants.TAG_DESTINATION_TEMPLATE, ActiveMQObservabilityConstants.NONE);
            boolean failed = commitRequested ? outcome != Outcome.COMMITTED : outcome == Outcome.ROLLBACK_FAILED;
            tags.put(ActiveMQObservabilityConstants.TAG_ERROR_TYPE,
                    ActiveMQObservabilityUtil.errorType(failed ? failure : null));
            tags.putAll(transactionTags(outcome, receives));
            if (receives) {
                ActiveMQTracingUtil.putBatchSize(tags, batch);
            } else if (traceSendCount > 1) {
                // Like an acknowledge of several messages, one commit publishes every send of the block.
                tags.put(ActiveMQObservabilityConstants.TAG_EVENT_BATCH_SIZE, String.valueOf(traceSendCount));
            }
            span.addTags(tags);
            if (failed) {
                span.addTag(ObservabilityConstants.TAG_KEY_ERROR, ObservabilityConstants.TAG_TRUE_VALUE);
                span.setStatus(StatusCode.ERROR);
            }
            if (receives) {
                // The span's outcome is the transaction's. It links to the messages the block settled, whose own
                // outcomes event_total counts.
                List<SettledMessage> settled = batch.messages();
                ActiveMQTracingUtil.linkSettled(span, settled,
                        parentSpan == null ? Map.of() : parentSpan.extractContextAsHttpHeaders());
            } else {
                sendLinks.forEach(link -> link.addTo(span));
            }
        } finally {
            span.finishSpan();
        }
    }

    // What happened to the transaction, as the RabbitMQ connector reports it: committed or rolled back. A failed
    // commit or rollback has no outcome: the span is marked as failed instead. The stage is settled for a session
    // that receives, and published for one that only sends, since its commit is what makes the sends visible to
    // consumers. The messages' own outcomes are counted in event_total.
    static Map<String, String> transactionTags(Outcome outcome, boolean receives) {
        Map<String, String> tags = new HashMap<>();
        tags.put(ActiveMQObservabilityConstants.TAG_EVENT_STAGE, receives
                ? ActiveMQObservabilityConstants.STAGE_SETTLED : ActiveMQObservabilityConstants.STAGE_PUBLISHED);
        if (outcome == Outcome.COMMITTED) {
            tags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME,
                    ActiveMQObservabilityConstants.OUTCOME_COMMITTED);
        } else if (outcome == Outcome.ROLLED_BACK) {
            tags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME,
                    ActiveMQObservabilityConstants.OUTCOME_ROLLED_BACK);
        }
        tags.put(ActiveMQObservabilityConstants.TAG_EVENT_OUTCOME_REASON, ActiveMQObservabilityConstants.NONE);
        return tags;
    }

    // Named like the spans the runtime starts for the module's calls: <org>/<module>/<object>:<action>.
    private static String operationName(String action) {
        Module module = ModuleUtils.getModule();
        String prefix = module == null ? ActiveMQObservabilityConstants.MODULE_ORG + "/"
                + ActiveMQObservabilityConstants.MODULE_ACTIVEMQ : module.getOrg() + "/" + module.getName();
        return prefix + "/" + ActiveMQObservabilityConstants.OBJECT_TRANSACTION + ":" + action;
    }
}
