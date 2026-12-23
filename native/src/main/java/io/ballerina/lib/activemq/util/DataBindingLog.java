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

import jakarta.jms.Message;
import org.apache.activemq.command.ActiveMQMessage;

import java.io.PrintStream;

/**
 * Prints the messages whose payload can't be bound to the requested type, and what happens to them.
 *
 * @since 0.1.0
 */
public final class DataBindingLog {
    private static final PrintStream ERR_OUT = System.err;

    private DataBindingLog() {
    }

    /**
     * Prints a data binding failure. The payload is left out, since it can be sensitive.
     *
     * @param message the message
     * @param outcome what happens to the message, continuing a sentence that starts with it
     * @param failure why its payload can't be bound
     */
    public static void print(Message message, String outcome, ActiveMQDatabindingException failure) {
        ActiveMQMessage activeMQMessage = (ActiveMQMessage) message;
        ERR_OUT.println(String.format("Message %s from %s %s. Reason: %s", activeMQMessage.getJMSMessageID(),
                activeMQMessage.getJMSDestination(), outcome, failure.getMessage()));
    }
}
