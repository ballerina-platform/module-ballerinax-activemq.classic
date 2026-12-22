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
import io.ballerina.lib.activemq.observability.ActiveMQSettlementUtil.UnsettledMessage;
import io.ballerina.lib.activemq.observability.ActiveMQTransactionTrace.Outcome;
import jakarta.jms.JMSException;
import jakarta.jms.Session;
import org.testng.annotations.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

/**
 * Settles messages tracked for a session end to end: the per-session list, the outcome rule, and the end of a
 * transaction block.
 */
public class ActiveMQSettlementTest {

    private static final EventSource SOURCE = EventSource.client(null);

    @Test
    public void aCommittedBlockAcceptsWhatItsSessionReceived() throws JMSException {
        Session session = session();
        track(session, 6, "ID:1", 0);
        track(session, 6, "ID:2", 0);
        SettledBatch batch = ActiveMQSettlementUtil.settleBlock(session, Outcome.COMMITTED);
        assertEquals(batch.messages(), List.of(
                new SettledMessage("ID:1", "accepted", "none"), new SettledMessage("ID:2", "accepted", "none")));
        assertTrue(batch.complete());
        // Settled once: the session has nothing left to settle.
        assertTrue(ActiveMQSettlementUtil.settleBlock(session, Outcome.COMMITTED).messages().isEmpty());
    }

    @Test
    public void aRolledBackBlockDeadLettersOnceTheRedeliveriesAreUsed() throws JMSException {
        Session session = session();
        track(session, 5, "ID:1", 4);
        track(session, 5, "ID:2", 5);
        assertEquals(ActiveMQSettlementUtil.settleBlock(session, Outcome.ROLLED_BACK).messages(), List.of(
                new SettledMessage("ID:1", "rejected", "redelivery_exhausted"),
                new SettledMessage("ID:2", "rejected", "redelivery_exhausted")));
    }

    @Test
    public void finishingABlockSettlesItsReceivingSession() throws JMSException {
        Session session = session();
        track(session, 6, "ID:1", 0);
        new ActiveMQTransactionTrace(ActiveMQObservabilityConstants.TYPE_LISTENER, true)
                .finish(session, false, Outcome.ROLLED_BACK, null);
        assertTrue(ActiveMQSettlementUtil.settleBlock(session, Outcome.COMMITTED).messages().isEmpty());
    }

    @Test
    public void aSendingSessionKeepsWhatItTracksWhenItsBlockEnds() throws JMSException {
        Session session = session();
        track(session, 6, "ID:1", 0);
        new ActiveMQTransactionTrace(ActiveMQObservabilityConstants.TYPE_CLIENT, false)
                .finish(session, true, Outcome.COMMITTED, null);
        assertEquals(ActiveMQSettlementUtil.settleBlock(session, Outcome.COMMITTED).messages().size(), 1);
    }

    @Test
    public void closingASessionReleasesWhatItTracked() throws JMSException {
        Session session = session();
        track(session, 6, "ID:1", 0);
        track(session, 6, "ID:2", 3);
        assertEquals(ActiveMQSettlementUtil.releaseUnsettled(session), List.of(
                new SettledMessage("ID:1", "released", "none"), new SettledMessage("ID:2", "released", "none")));
        assertTrue(ActiveMQSettlementUtil.releaseUnsettled(session).isEmpty());
        assertTrue(ActiveMQSettlementUtil.settleBlock(session, Outcome.COMMITTED).messages().isEmpty());
    }

    @Test
    public void aSessionRollbackReleasesWhatItTracked() throws JMSException {
        Session session = session();
        track(session, 6, "ID:1", 0);
        track(session, 6, "ID:2", 2);
        ActiveMQSettlementUtil.SettlementScope scope = ActiveMQSettlementUtil.scope(session);
        assertEquals(ActiveMQSettlementUtil.settleSessionRollback(session, scope), List.of(
                new SettledMessage("ID:1", "released", "none"), new SettledMessage("ID:2", "released", "none")));
        assertTrue(ActiveMQSettlementUtil.settleBlock(session, Outcome.COMMITTED).messages().isEmpty());
    }

    @Test
    public void aSessionRollbackDeadLettersOnceTheRedeliveriesAreUsed() throws JMSException {
        Session session = session();
        track(session, 3, "ID:1", 3);
        ActiveMQSettlementUtil.SettlementScope scope = ActiveMQSettlementUtil.scope(session);
        assertEquals(ActiveMQSettlementUtil.settleSessionRollback(session, scope),
                List.of(new SettledMessage("ID:1", "rejected", "redelivery_exhausted")));
    }

    @Test
    public void sessionsAreSettledSeparately() throws JMSException {
        Session first = session();
        Session second = session();
        track(first, 6, "ID:1", 0);
        track(second, 6, "ID:2", 0);
        ActiveMQSettlementUtil.settleBlock(first, Outcome.COMMITTED);
        assertEquals(ActiveMQSettlementUtil.settleBlock(second, Outcome.COMMITTED).messages(),
                List.of(new SettledMessage("ID:2", "accepted", "none")));
    }

    @Test
    public void aFailedRollbackLeavesItsMessagesForTheSessionsClose() throws JMSException {
        Session session = session();
        track(session, 6, "ID:1", 0);
        assertTrue(ActiveMQSettlementUtil.settleBlock(session, Outcome.ROLLBACK_FAILED).messages().isEmpty());
        assertEquals(ActiveMQSettlementUtil.releaseUnsettled(session),
                List.of(new SettledMessage("ID:1", "released", "none")));
    }

    @Test
    public void anAcknowledgeSettlesAClientAcknowledgeSession() throws JMSException {
        Session session = session(Session.CLIENT_ACKNOWLEDGE);
        track(session, 6, "ID:1", 0);
        ActiveMQSettlementUtil.settleAcknowledge(null, session, false);
        assertTrue(ActiveMQSettlementUtil.releaseUnsettled(session).isEmpty());
    }

    @Test
    public void aRejectedAcknowledgeKeepsTheMessagesForARetry() throws JMSException {
        Session session = session(Session.CLIENT_ACKNOWLEDGE);
        track(session, 6, "ID:1", 0);
        track(session, 6, "ID:2", 0);
        // The broker rejected a synchronous acknowledge: the session still holds both messages.
        ActiveMQSettlementUtil.settleAcknowledge(null, session, true, false);
        // A recover or close later hands them back, and settles both.
        assertEquals(ActiveMQSettlementUtil.releaseUnsettled(session), List.of(
                new SettledMessage("ID:1", "released", "none"), new SettledMessage("ID:2", "released", "none")));
    }

    @Test
    public void aRetriedAcknowledgeAcceptsWhatTheRejectedOneLeft() throws JMSException {
        Session session = session(Session.CLIENT_ACKNOWLEDGE);
        track(session, 6, "ID:1", 0);
        ActiveMQSettlementUtil.settleAcknowledge(null, session, true, false);
        ActiveMQSettlementUtil.settleAcknowledge(null, session, false, false);
        assertTrue(ActiveMQSettlementUtil.releaseUnsettled(session).isEmpty());
    }

    @Test
    public void aFailedAcknowledgeOnALostConnectionReleasesTheMessages() throws JMSException {
        Session session = session(Session.CLIENT_ACKNOWLEDGE);
        track(session, 6, "ID:1", 0);
        ActiveMQSettlementUtil.settleAcknowledge(null, session, true, true);
        assertTrue(ActiveMQSettlementUtil.releaseUnsettled(session).isEmpty());
    }

    @Test
    public void aSessionThatIsntActiveMQsIsTakenToHaveHandedItsMessagesBack() {
        assertTrue(ActiveMQSettlementUtil.isHandedBack(session()));
        assertTrue(ActiveMQSettlementUtil.isHandedBack(null));
    }

    @Test
    public void anAcknowledgeLeavesATransactedSessionToItsCommitOrRollback() throws JMSException {
        Session session = session(Session.SESSION_TRANSACTED);
        track(session, 6, "ID:1", 0);
        // JMS ignores an acknowledge in a transacted session.
        ActiveMQSettlementUtil.settleAcknowledge(null, session, false);
        assertEquals(ActiveMQSettlementUtil.settleBlock(session, Outcome.COMMITTED).messages(),
                List.of(new SettledMessage("ID:1", "accepted", "none")));
    }

    @Test
    public void anAcknowledgeLeavesWhatTheSessionReceivedAfterItsScopeTracked() throws JMSException {
        Session session = session(Session.CLIENT_ACKNOWLEDGE);
        track(session, 6, "ID:1", 0);
        ActiveMQSettlementUtil.SettlementScope scope = ActiveMQSettlementUtil.scope(session);
        // Delivered while the acknowledge ran: it may not be acknowledged.
        track(session, 6, "ID:2", 0);
        ActiveMQSettlementUtil.settleAcknowledge(null, session, scope, false);
        assertEquals(ActiveMQSettlementUtil.releaseUnsettled(session),
                List.of(new SettledMessage("ID:2", "released", "none")));
    }

    @Test
    public void aRedeliveryAfterTheScopeStaysTracked() throws JMSException {
        Session session = session();
        track(session, 6, "ID:1", 0);
        ActiveMQSettlementUtil.SettlementScope scope = ActiveMQSettlementUtil.scope(session);
        // The same message delivered again after the scope was captured is a different delivery.
        track(session, 6, "ID:1", 1);
        assertTrue(ActiveMQSettlementUtil.settleBlock(session, Outcome.COMMITTED, scope).messages().isEmpty());
        assertEquals(ActiveMQSettlementUtil.releaseUnsettled(session),
                List.of(new SettledMessage("ID:1", "released", "none")));
    }

    @Test
    public void aBlockSettlesOnlyWhatItsScopeCovers() throws JMSException {
        Session session = session();
        track(session, 6, "ID:1", 0);
        ActiveMQSettlementUtil.SettlementScope scope = ActiveMQSettlementUtil.scope(session);
        track(session, 6, "ID:2", 0);
        assertEquals(ActiveMQSettlementUtil.settleBlock(session, Outcome.COMMITTED, scope).messages(),
                List.of(new SettledMessage("ID:1", "accepted", "none")));
        assertEquals(ActiveMQSettlementUtil.settleBlock(session, Outcome.COMMITTED).messages(),
                List.of(new SettledMessage("ID:2", "accepted", "none")));
    }

    @Test
    public void aSessionRollbackSettlesOnlyWhatItsScopeCovers() throws JMSException {
        Session session = session();
        track(session, 6, "ID:1", 0);
        ActiveMQSettlementUtil.SettlementScope scope = ActiveMQSettlementUtil.scope(session);
        track(session, 6, "ID:2", 0);
        assertEquals(ActiveMQSettlementUtil.settleSessionRollback(session, scope),
                List.of(new SettledMessage("ID:1", "released", "none")));
        assertEquals(ActiveMQSettlementUtil.releaseUnsettled(session),
                List.of(new SettledMessage("ID:2", "released", "none")));
    }

    @Test
    public void aScopeCoversTheMessagesDroppedBeforeIt() throws JMSException {
        Session session = session();
        trackUpToTheLimitAndOneMore(session);
        ActiveMQSettlementUtil.SettlementScope scope = ActiveMQSettlementUtil.scope(session);
        assertFalse(ActiveMQSettlementUtil.settleBlock(session, Outcome.COMMITTED, scope).complete());
        assertTrue(ActiveMQSettlementUtil.settleBlock(session, Outcome.COMMITTED).complete());
    }

    @Test
    public void aDropOfACapturedDeliveryAfterTheScopeMakesItIncomplete() throws JMSException {
        Session session = session();
        for (int i = 0; i < ActiveMQObservabilityConstants.MAX_TRACKED_DELIVERIES; i++) {
            track(session, 6, "ID:" + i, 0);
        }
        ActiveMQSettlementUtil.SettlementScope scope = ActiveMQSettlementUtil.scope(session);
        // Arrives before the settlement and drops the oldest delivery, which the scope covered.
        track(session, 6, "ID:new", 0);
        SettledBatch batch = ActiveMQSettlementUtil.settleBlock(session, Outcome.COMMITTED, scope);
        assertEquals(batch.messages().size(), ActiveMQObservabilityConstants.MAX_TRACKED_DELIVERIES - 1);
        assertFalse(batch.complete());
    }

    @Test
    public void aDropOfANewerDeliveryIsLeftForTheNextSettlement() throws JMSException {
        Session session = session();
        int limit = ActiveMQObservabilityConstants.MAX_TRACKED_DELIVERIES;
        for (int i = 0; i < limit; i++) {
            track(session, 6, "ID:old" + i, 0);
        }
        ActiveMQSettlementUtil.SettlementScope scope = ActiveMQSettlementUtil.scope(session);
        // Drops every captured delivery and one newer one.
        for (int i = 0; i <= limit; i++) {
            track(session, 6, "ID:new" + i, 0);
        }
        SettledBatch scoped = ActiveMQSettlementUtil.settleBlock(session, Outcome.COMMITTED, scope);
        assertTrue(scoped.messages().isEmpty());
        assertFalse(scoped.complete());
        // The newer drop belongs to the next settlement.
        assertFalse(ActiveMQSettlementUtil.settleBlock(session, Outcome.COMMITTED).complete());
    }

    @Test
    public void aDropAfterTheScopeIsLeftForTheNextSettlement() throws JMSException {
        Session session = session();
        ActiveMQSettlementUtil.SettlementScope scope = ActiveMQSettlementUtil.scope(session);
        trackUpToTheLimitAndOneMore(session);
        assertTrue(ActiveMQSettlementUtil.settleBlock(session, Outcome.COMMITTED, scope).complete());
        assertFalse(ActiveMQSettlementUtil.settleBlock(session, Outcome.COMMITTED).complete());
    }

    @Test
    public void aSettlementOfSeveralMessagesHasABatchSize() {
        Map<String, String> tags = new HashMap<>();
        ActiveMQTracingUtil.putBatchSize(tags, batch(3, true));
        assertEquals(tags, Map.of("event.batch_size", "3"));
    }

    @Test
    public void aSettlementOfOneMessageHasNoBatchSize() {
        Map<String, String> tags = new HashMap<>();
        ActiveMQTracingUtil.putBatchSize(tags, batch(1, true));
        ActiveMQTracingUtil.putBatchSize(tags, SettledBatch.EMPTY);
        assertTrue(tags.isEmpty());
    }

    @Test
    public void aSettlementThatCoversADroppedMessageHasNoBatchSize() {
        Map<String, String> tags = new HashMap<>();
        ActiveMQTracingUtil.putBatchSize(tags, batch(3, false));
        assertTrue(tags.isEmpty());
    }

    @Test
    public void aSettlementOfSeveralMessagesHasTheirSharedOutcomeOnTheSpan() {
        assertEquals(ActiveMQTracingUtil.settlementTags(batch(3, true)), Map.of("event.stage", "settled",
                "event.outcome", "accepted", "event.outcome_reason", "none", "event.batch_size", "3"));
    }

    @Test
    public void aSettlementOfOneMessageNamesIt() {
        assertEquals(ActiveMQTracingUtil.settlementTags(batch(1, true)), Map.of("event.stage", "settled",
                "event.outcome", "accepted", "event.outcome_reason", "none", "event.id", "ID:1"));
    }

    @Test
    public void aSettlementWithoutASharedOutcomeOrReasonHasNeitherOnTheSpan() {
        SettledBatch mixed = new SettledBatch(List.of(new SettledMessage("ID:1", "accepted", "none"),
                new SettledMessage("ID:2", "released", "ack_failed")), true);
        assertEquals(ActiveMQTracingUtil.settlementTags(mixed),
                Map.of("event.stage", "settled", "event.batch_size", "2"));
    }

    @Test
    public void aSettlementOfAMessageWithoutAnIdLeavesItOut() {
        SettledBatch batch = new SettledBatch(List.of(new SettledMessage(null, "accepted", "none")), true);
        assertEquals(ActiveMQTracingUtil.settlementTags(batch), Map.of("event.stage", "settled",
                "event.outcome", "accepted", "event.outcome_reason", "none"));
        assertTrue(ActiveMQTracingUtil.linkAttributes(null, null).isEmpty());
    }

    @Test
    public void aFailedRollbackSettlesNothing() throws JMSException {
        assertEquals(ActiveMQSettlementUtil.settledByBlock(List.of(new UnsettledMessage("ID:1", 0, "orders",
                Map.of())), 6, Outcome.ROLLBACK_FAILED), List.of());
    }

    private static SettledBatch batch(int size, boolean complete) {
        List<SettledMessage> messages = new ArrayList<>();
        for (int i = 1; i <= size; i++) {
            messages.add(new SettledMessage("ID:" + i, "accepted", "none"));
        }
        return new SettledBatch(messages, complete);
    }

    private static void track(Session session, int maxRedeliveries, String messageId, int redeliveryCounter) {
        ActiveMQSettlementUtil.track(session, maxRedeliveries, SOURCE,
                new UnsettledMessage(messageId, redeliveryCounter, "orders", Map.of()));
    }

    // Tracks one message more than the session keeps, so that the oldest is dropped.
    private static void trackUpToTheLimitAndOneMore(Session session) {
        for (int i = 0; i <= ActiveMQObservabilityConstants.MAX_TRACKED_DELIVERIES; i++) {
            track(session, 6, "ID:" + i, 0);
        }
    }

    // A session the settlement code only uses as a key.
    private static Session session() {
        return session(-1);
    }

    // A session that also reports its acknowledge mode, or none when -1.
    private static Session session(int acknowledgeMode) {
        return (Session) Proxy.newProxyInstance(Session.class.getClassLoader(), new Class<?>[] {Session.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "toString" -> "session";
                    case "getAcknowledgeMode" -> {
                        if (acknowledgeMode < 0) {
                            throw new AssertionError("Unexpected JMS operation: getAcknowledgeMode");
                        }
                        yield acknowledgeMode;
                    }
                    default -> throw new AssertionError("Unexpected JMS operation: " + method.getName());
                });
    }
}
