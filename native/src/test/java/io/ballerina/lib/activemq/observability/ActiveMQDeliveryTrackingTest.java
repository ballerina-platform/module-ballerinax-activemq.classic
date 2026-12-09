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

import io.ballerina.lib.activemq.observability.ActiveMQObservabilityUtil.ServerEndpoint;
import io.ballerina.lib.activemq.observability.ActiveMQSettlementUtil.Deliveries;
import io.ballerina.lib.activemq.observability.ActiveMQSettlementUtil.UnsettledMessage;
import jakarta.jms.JMSException;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.util.List;
import java.util.Map;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

public class ActiveMQDeliveryTrackingTest {

    private static final String SEND = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    private static final String HANDLER = "00-4bf92f3577b34da6a3ce929d0e0e4736-b7ad6b7169203331-01";

    @Test
    public void settlementTakesEveryMessageInArrivalOrder() {
        Deliveries deliveries = new Deliveries(6, EventSource.client(null), ServerEndpoint.UNKNOWN, null);
        deliveries.track(unsettled("ID:1", 0));
        deliveries.track(unsettled("ID:2", 1));
        deliveries.track(unsettled("ID:3", 0));
        assertEquals(deliveries.settleAll(), List.of(unsettled("ID:1", 0),
                unsettled("ID:2", 1), unsettled("ID:3", 0)));
        assertEquals(deliveries.size(), 0);
        assertTrue(deliveries.settleAll().isEmpty());
    }

    @Test
    public void trackingIsBoundedByDroppingTheOldest() {
        Deliveries deliveries = new Deliveries(6, EventSource.client(null), ServerEndpoint.UNKNOWN, null);
        int limit = ActiveMQObservabilityConstants.MAX_TRACKED_DELIVERIES;
        for (int i = 0; i < limit + 5; i++) {
            deliveries.track(unsettled("ID:" + i, 0));
        }
        List<UnsettledMessage> settled = deliveries.settleAll();
        assertEquals(settled.size(), limit);
        assertEquals(settled.get(0).messageId(), "ID:5");
        assertEquals(settled.get(limit - 1).messageId(), "ID:" + (limit + 4));
    }

    @Test
    public void aSettlementIsCompleteWhenNothingWasDropped() {
        Deliveries deliveries = new Deliveries(6, EventSource.client(null), ServerEndpoint.UNKNOWN, null);
        deliveries.track(unsettled("ID:1", 0));
        deliveries.track(unsettled("ID:2", 0));
        Deliveries.Taken taken = deliveries.takeAll();
        assertEquals(taken.messages().size(), 2);
        assertTrue(taken.complete());
    }

    @Test
    public void aSettlementAfterADropIsIncompleteAndTheNextIsComplete() {
        Deliveries deliveries = new Deliveries(6, EventSource.client(null), ServerEndpoint.UNKNOWN, null);
        int limit = ActiveMQObservabilityConstants.MAX_TRACKED_DELIVERIES;
        for (int i = 0; i < limit + 1; i++) {
            deliveries.track(unsettled("ID:" + i, 0));
        }
        Deliveries.Taken taken = deliveries.takeAll();
        assertEquals(taken.messages().size(), limit);
        assertFalse(taken.complete());
        // That settlement also settled the dropped message, so the next one counts everything it settles.
        deliveries.track(unsettled("ID:next", 0));
        assertTrue(deliveries.takeAll().complete());
    }

    @DataProvider
    public Object[][] rollbacks() {
        return new Object[][] {
                // A rollback counts one more redelivery; past maximumRedeliveries the message is dead-lettered.
                {0, 6, "released"},
                {5, 6, "released"},
                {6, 6, "rejected"},
                {7, 6, "rejected"},
                {0, 0, "rejected"},
                // -1 means no limit.
                {100, -1, "released"},
        };
    }

    @Test(dataProvider = "rollbacks")
    public void rollbackOutcomeFollowsTheRedeliveryPolicy(int redeliveryCounter, int maxRedeliveries,
                                                          String outcome) {
        assertEquals(ActiveMQSettlementUtil.rollbackOutcome(redeliveryCounter, maxRedeliveries), outcome);
    }

    @Test
    public void unsettledMessageReadsTheRedeliveryCounter() throws JMSException {
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setJMSMessageID("ID:host-1:1:1:1:1");
        message.setRedeliveryCounter(3);
        assertEquals(UnsettledMessage.of(message), unsettled("ID:host-1:1:1:1:1", 3));
    }

    @Test
    public void unsettledMessageReadsNoTraceContextWithTracingOff() throws JMSException {
        // The unit tests run with tracing off, when nothing is written or read (spec 8.2): metrics alone track it.
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setJMSMessageID("ID:1");
        message.setStringProperty("traceparent", SEND);
        assertEquals(UnsettledMessage.of(message).linkContext(), Map.of());
    }

    @Test
    public void relinkingKeepsTheArrivalOrder() {
        Deliveries deliveries = new Deliveries(6, EventSource.client(null), ServerEndpoint.UNKNOWN, null);
        deliveries.track(unsettled("ID:1", 0));
        deliveries.track(unsettled("ID:2", 0));
        deliveries.link("ID:1", Map.of("traceparent", HANDLER));
        deliveries.link("ID:unknown", Map.of("traceparent", HANDLER));
        assertEquals(deliveries.settleAll(), List.of(
                new UnsettledMessage("ID:1", 0, "none", Map.of("traceparent", HANDLER)), unsettled("ID:2", 0)));
    }

    @Test
    public void aMessageTrackedAgainIsTheNewest() {
        Deliveries deliveries = new Deliveries(6, EventSource.client(null), ServerEndpoint.UNKNOWN, null);
        deliveries.track(unsettled("ID:1", 0));
        deliveries.track(unsettled("ID:2", 0));
        deliveries.track(unsettled("ID:1", 1));
        assertEquals(deliveries.settleAll(), List.of(unsettled("ID:2", 0), unsettled("ID:1", 1)));
    }

    @Test
    public void closedDeliveriesTrackNothingMore() {
        Deliveries deliveries = new Deliveries(6, EventSource.client(null), ServerEndpoint.UNKNOWN, null);
        deliveries.track(unsettled("ID:1", 0));
        assertEquals(deliveries.close(), List.of(unsettled("ID:1", 0)));
        // Received while the session closed: the close has already released what the session had.
        deliveries.track(unsettled("ID:2", 0));
        assertEquals(deliveries.size(), 0);
    }

    @Test
    public void linkPointsToTheSpanWithTheSameTraceAndSpanIds() {
        ActiveMQSpanLink link = new ActiveMQSpanLink(Map.of("traceparent", SEND), Map.of());
        assertTrue(link.pointsTo(Map.of("traceparent", SEND)));
        assertFalse(link.pointsTo(Map.of("traceparent", HANDLER)));
        assertFalse(link.pointsTo(Map.of()));
        assertFalse(new ActiveMQSpanLink(Map.of(), Map.of()).pointsTo(Map.of("traceparent", SEND)));
    }

    @Test
    public void linksAreSupportedAndAFailedLinkIsIgnored() {
        // The tests run on the 2201.14.2 runtime the connector is built against, which has BSpan.addLink.
        assertTrue(ActiveMQSpanLink.isSupported());
        new ActiveMQSpanLink(Map.of("traceparent", SEND), Map.of()).addTo(null);
        assertTrue(ActiveMQSpanLink.isSupported());
    }

    private static UnsettledMessage unsettled(String messageId, int redeliveryCounter) {
        return new UnsettledMessage(messageId, redeliveryCounter, "none", Map.of());
    }
}
