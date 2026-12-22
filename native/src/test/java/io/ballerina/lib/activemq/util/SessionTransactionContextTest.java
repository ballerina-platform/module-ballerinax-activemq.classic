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

import io.ballerina.lib.activemq.util.SessionTransactionContext.RolledBackInsteadException;
import jakarta.jms.JMSException;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

public class SessionTransactionContextTest {

    @Test
    public void aCommitThatRolledBackInsteadIsntAFailedRollback() {
        RolledBackInsteadException exception = new RolledBackInsteadException(null);
        assertFalse(exception.rollbackFailed());
        assertNull(exception.getLinkedException());
        assertEquals(exception.getMessage(), "onMessage failed while the transaction was using its session");
    }

    @Test
    public void aCommitWhoseRollbackFailedKeepsTheCause() {
        JMSException cause = new JMSException("connection lost");
        RolledBackInsteadException exception = new RolledBackInsteadException(cause);
        assertTrue(exception.rollbackFailed());
        assertSame(exception.getLinkedException(), cause);
        assertEquals(exception.getMessage(), "onMessage failed while the transaction was using its session, and "
                + "rolling it back failed: connection lost");
    }
}
