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
import io.ballerina.lib.activemq.observability.ActiveMQSettlementUtil.UnsettledMessage;
import io.ballerina.lib.activemq.observability.ActiveMQTransactionTrace.Outcome;
import jakarta.jms.JMSException;
import org.testng.annotations.Test;

import java.util.List;
import java.util.Map;

import static org.testng.Assert.assertEquals;

public class ActiveMQTransactionTraceTest {

    private static final List<UnsettledMessage> RECEIVED = List.of(
            new UnsettledMessage("ID:1", 0, "orders", Map.of()), new UnsettledMessage("ID:2", 5, "orders", Map.of()));

    @Test
    public void aCommittedTransactionIsCommitted() {
        assertEquals(ActiveMQTransactionTrace.transactionTags(Outcome.COMMITTED, true), Map.of(
                "event.stage", "settled", "event.outcome", "committed", "event.outcome_reason", "none"));
    }

    @Test
    public void aRolledBackTransactionIsRolledBack() {
        assertEquals(ActiveMQTransactionTrace.transactionTags(Outcome.ROLLED_BACK, true), Map.of(
                "event.stage", "settled", "event.outcome", "rolled_back", "event.outcome_reason", "none"));
    }

    @Test
    public void aFailedCommitHasNoOutcome() {
        assertEquals(ActiveMQTransactionTrace.transactionTags(Outcome.COMMIT_FAILED, true), Map.of(
                "event.stage", "settled", "event.outcome_reason", "none"));
    }

    @Test
    public void aSendingSessionsCommitPublishes() {
        // Its commit is what makes the sends visible to consumers: nothing is consumed.
        assertEquals(ActiveMQTransactionTrace.transactionTags(Outcome.COMMITTED, false), Map.of(
                "event.stage", "published", "event.outcome", "committed", "event.outcome_reason", "none"));
        assertEquals(ActiveMQTransactionTrace.transactionTags(Outcome.ROLLED_BACK, false), Map.of(
                "event.stage", "published", "event.outcome", "rolled_back", "event.outcome_reason", "none"));
    }

    @Test
    public void aCommittedBlockAcceptsWhatItReceived() throws JMSException {
        assertEquals(ActiveMQSettlementUtil.settledByBlock(RECEIVED, 6, Outcome.COMMITTED), List.of(
                new SettledMessage("ID:1", "accepted", "none"), new SettledMessage("ID:2", "accepted", "none")));
    }

    @Test
    public void aFailedCommitReleasesWhatItReceived() throws JMSException {
        assertEquals(ActiveMQSettlementUtil.settledByBlock(RECEIVED, 6, Outcome.COMMIT_FAILED), List.of(
                new SettledMessage("ID:1", "released", "commit_failed"),
                new SettledMessage("ID:2", "released", "commit_failed")));
    }

    @Test
    public void aRollbackReleasesOrDeadLettersWhatItReceived() throws JMSException {
        assertEquals(ActiveMQSettlementUtil.settledByBlock(RECEIVED, 6, Outcome.ROLLED_BACK), List.of(
                new SettledMessage("ID:1", "released", "none"), new SettledMessage("ID:2", "released", "none")));
        // The most recent message has used all 5 redeliveries, so ActiveMQ dead-letters the whole batch.
        assertEquals(ActiveMQSettlementUtil.settledByBlock(RECEIVED, 5, Outcome.ROLLED_BACK), List.of(
                new SettledMessage("ID:1", "rejected", "redelivery_exhausted"),
                new SettledMessage("ID:2", "rejected", "redelivery_exhausted")));
    }

    @Test
    public void finishingWithoutTracingSettlesNothingAndDoesNotFail() {
        ActiveMQTransactionTrace trace = new ActiveMQTransactionTrace("client", true);
        trace.finish(null, true, Outcome.COMMITTED, null);
        trace.finish(null, false, Outcome.ROLLED_BACK, null);
    }
}
