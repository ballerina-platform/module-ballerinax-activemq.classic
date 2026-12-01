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

import io.ballerina.runtime.observability.metrics.StatisticConfig;
import org.apache.activemq.command.ActiveMQQueue;
import org.apache.activemq.command.ActiveMQTopic;
import org.testng.annotations.Test;

import java.time.Duration;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

public class ActiveMQMetricsUtilTest {

    // Spec 7.6: the base set, which every event_* metric carries.
    private static final Set<String> BASE_KEYS = Set.of("module", "protocol", "type", "server.address",
            "server.port", "destination.template", "destination.kind", "consumer.group", "destination.partition");

    @Test
    public void eventTotalHasTheBaseSetAndItsOwnKeys() {
        Map<String, String> tags = ActiveMQMetricsUtil.eventTotalTags(null,
                EventSource.client(new ActiveMQQueue("orders?consumer.exclusive=true")), "published", "success",
                "none", "none");
        Set<String> keys = new HashSet<>(BASE_KEYS);
        keys.addAll(Set.of("error.type", "event.stage", "event.outcome", "event.outcome_reason", "handler.name",
                "event.type", "event.backfill"));
        assertEquals(tags.keySet(), keys);
        assertEquals(tags.get("type"), "client");
        assertEquals(tags.get("destination.template"), "orders");
        assertEquals(tags.get("destination.kind"), "queue");
        assertEquals(tags.get("handler.name"), "none");
        assertEquals(tags.get("event.type"), "message");
        assertEquals(tags.get("event.backfill"), "none");
        assertEquals(tags.get("destination.partition"), "none");
        // An unknown connection has no broker address.
        assertEquals(tags.get("server.address"), "none");
    }

    @Test
    public void bytesTransferredHasTheBaseSetAndDirection() {
        Map<String, String> tags = ActiveMQMetricsUtil.bytesTransferredTags(null,
                EventSource.client(new ActiveMQTopic("orders")), "outbound");
        Set<String> keys = new HashSet<>(BASE_KEYS);
        keys.add("direction");
        assertEquals(tags.keySet(), keys);
        assertEquals(tags.get("direction"), "outbound");
        assertEquals(tags.get("destination.kind"), "topic");
    }

    @Test
    public void aSendWithoutADestinationIsCountedUnderNone() {
        EventSource source = EventSource.client(null);
        assertEquals(source, new EventSource("client", "none", "none", "none", "none"));
    }

    @Test
    public void aListenerCountsUnderItsServiceAndHandler() {
        EventSource source = EventSource.listener("Consumer.billing.VirtualTopic.orders", "queue", null, "onMessage");
        assertEquals(source, new EventSource("listener", "Consumer.billing.VirtualTopic.orders", "queue",
                "billing", "onMessage"));
    }

    @Test
    public void aVirtualTopicConsumerQueueCountsUnderItsGroup() {
        assertEquals(EventSource.client(new ActiveMQQueue("Consumer.A.VirtualTopic.orders")).consumerGroup(), "A");
    }

    @Test
    public void durationsUseTheStatisticConfigOfEveryEventConnector() {
        StatisticConfig config = ActiveMQMetricsUtil.DURATION_STATISTIC_CONFIG;
        assertTrue(Arrays.equals(config.getPercentiles(), new double[]{0.5, 0.75, 0.9, 0.95, 0.99}));
        assertEquals(config.getTimeWindow(), Duration.ofMinutes(5));
        assertEquals(config.getBuckets(), 10);
    }
}
