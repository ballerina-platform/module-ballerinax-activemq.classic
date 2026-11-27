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

import io.ballerina.lib.activemq.observability.ActiveMQTracingUtil.Deliveries;
import io.ballerina.lib.activemq.observability.ActiveMQTracingUtil.UnsettledMessage;
import jakarta.jms.JMSException;
import org.apache.activemq.command.ActiveMQTextMessage;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.util.List;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

public class ActiveMQDeliveryTrackingTest {

    @Test
    public void settlementTakesEveryMessageInArrivalOrder() {
        Deliveries deliveries = new Deliveries(6);
        deliveries.track(new UnsettledMessage("ID:1", 0));
        deliveries.track(new UnsettledMessage("ID:2", 1));
        deliveries.track(new UnsettledMessage("ID:3", 0));
        assertEquals(deliveries.settleAll(), List.of(new UnsettledMessage("ID:1", 0),
                new UnsettledMessage("ID:2", 1), new UnsettledMessage("ID:3", 0)));
        assertEquals(deliveries.size(), 0);
        assertTrue(deliveries.settleAll().isEmpty());
    }

    @Test
    public void trackingIsBoundedByDroppingTheOldest() {
        Deliveries deliveries = new Deliveries(6);
        int limit = ActiveMQObservabilityConstants.MAX_TRACKED_DELIVERIES;
        for (int i = 0; i < limit + 5; i++) {
            deliveries.track(new UnsettledMessage("ID:" + i, 0));
        }
        List<UnsettledMessage> settled = deliveries.settleAll();
        assertEquals(settled.size(), limit);
        assertEquals(settled.get(0).messageId(), "ID:5");
        assertEquals(settled.get(limit - 1).messageId(), "ID:" + (limit + 4));
    }

    @DataProvider
    public Object[][] rollbacks() {
        return new Object[][] {
                // A rollback counts one more redelivery; past maximumRedeliveries the message is dead-lettered.
                {0, 6, "released"},
                {5, 6, "released"},
                {6, 6, "dead_lettered"},
                {7, 6, "dead_lettered"},
                {0, 0, "dead_lettered"},
                // -1 means no limit.
                {100, -1, "released"},
        };
    }

    @Test(dataProvider = "rollbacks")
    public void rollbackOutcomeFollowsTheRedeliveryPolicy(int redeliveryCounter, int maxRedeliveries,
                                                          String outcome) {
        assertEquals(ActiveMQTracingUtil.rollbackOutcome(redeliveryCounter, maxRedeliveries), outcome);
    }

    @Test
    public void unsettledMessageReadsTheRedeliveryCounter() throws JMSException {
        ActiveMQTextMessage message = new ActiveMQTextMessage();
        message.setJMSMessageID("ID:host-1:1:1:1:1");
        message.setRedeliveryCounter(3);
        assertEquals(UnsettledMessage.of(message), new UnsettledMessage("ID:host-1:1:1:1:1", 3));
    }
}
