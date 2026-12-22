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

import jakarta.jms.Destination;
import jakarta.jms.JMSException;
import jakarta.jms.Queue;
import jakarta.jms.Topic;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;

/**
 * Names destinations that aren't ActiveMQ's own classes, which a message from another JMS provider can carry.
 */
public class ForeignDestinationTest {

    @Test
    public void aQueueOrTopicHasItsNameWithoutOptions() {
        assertEquals(ActiveMQObservabilityUtil.destinationName(queue("orders?consumer.exclusive=true")), "orders");
        assertEquals(ActiveMQObservabilityUtil.destinationName((Topic) () -> "prices"), "prices");
    }

    @Test
    public void aDestinationWithoutAReadableNameIsNone() {
        assertEquals(ActiveMQObservabilityUtil.destinationName(queue(null)), "none");
        assertEquals(ActiveMQObservabilityUtil.destinationName(new Destination() { }), "none");
        assertEquals(ActiveMQObservabilityUtil.destinationName((Topic) () -> {
            throw new JMSException("no name");
        }), "none");
    }

    private static Queue queue(String name) {
        return () -> name;
    }
}
