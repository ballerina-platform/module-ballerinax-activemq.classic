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

import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.Session;
import org.testng.annotations.Test;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

public class SessionResourceUtilsTest {

    @Test
    public void aConnectionThatFailsToStopIsStillClosed() {
        List<String> calls = new ArrayList<>();
        AtomicBoolean closed = new AtomicBoolean();

        Object result = SessionResourceUtils.close(new Object(), failingOn(Connection.class, "stop", calls),
                closed::get, () -> closed.set(true), "consumer");

        assertNull(result);
        assertEquals(calls, List.of("stop", "close"));
        assertTrue(closed.get());
    }

    @Test
    public void aFailedInitClosesTheConnectionEvenIfItsSessionFailsToClose() {
        List<String> connectionCalls = new ArrayList<>();
        List<String> sessionCalls = new ArrayList<>();

        SessionResourceUtils.cleanupOnInitFailure(failingOn(Connection.class, "none", connectionCalls),
                failingOn(Session.class, "close", sessionCalls));

        assertEquals(sessionCalls, List.of("close"));
        assertEquals(connectionCalls, List.of("close"));
    }

    @Test
    public void anUnknownAcknowledgementModeIsRejected() {
        JMSException failure = expectThrows(JMSException.class, () -> CommonUtils.getAcknowledgementMode("LATER"));
        assertEquals(failure.getMessage(), "Unrecognized acknowledgement mode: LATER");
    }

    // A JMS object that records the calls it gets and fails the given one.
    private static <T> T failingOn(Class<T> type, String failing, List<String> calls) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
                (proxy, method, args) -> {
                    calls.add(method.getName());
                    if (failing.equals(method.getName())) {
                        throw new JMSException(failing + " failed");
                    }
                    return null;
                }));
    }
}
