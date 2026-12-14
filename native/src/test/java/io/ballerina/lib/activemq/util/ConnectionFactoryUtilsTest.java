/*
 * Copyright (c) 2026, WSO2 LLC. (http://www.wso2.com)
 *
 * WSO2 LLC. licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.ballerina.lib.activemq.util;

import io.ballerina.runtime.api.creators.TypeCreator;
import io.ballerina.runtime.api.creators.ValueCreator;
import io.ballerina.runtime.api.types.PredefinedTypes;
import io.ballerina.runtime.api.utils.StringUtils;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BString;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.testng.annotations.Test;

import java.util.Map;
import java.util.Properties;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;

public class ConnectionFactoryUtilsTest {

    private static final String URL = "tcp://localhost:61616";

    @Test
    public void brokerUrlPropertiesAreLeftOut() {
        Properties properties = ConnectionFactoryUtils.buildConnectionProperties(connectionProperties(Map.of(
                "brokerURL", "tcp://other:61616",
                "java.naming.provider.url", "tcp://other:61617",
                "nonBlockingRedelivery", "true")));

        assertFalse(properties.containsKey("brokerURL"));
        assertFalse(properties.containsKey("java.naming.provider.url"));
        assertEquals(properties.getProperty("nonBlockingRedelivery"), "true");
    }

    @Test
    public void urlParameterIsTheBrokerUrl() throws Exception {
        ConnectionConfig config = new ConnectionConfig(null, null, "client", null, false, true, null, null,
                connectionProperties(Map.of("brokerURL", "tcp://other:61616",
                        "java.naming.provider.url", "tcp://other:61617")));

        ActiveMQConnectionFactory factory = ConnectionFactoryUtils.createConnectionFactory(URL, config);

        assertEquals(factory.getBrokerURL(), URL);
    }

    @Test
    public void aCapitalizedBrokerUrlCantOverrideTheUrlParameter() throws Exception {
        // ActiveMQ ignores the case of a property's first letter, so BrokerURL would set the broker URL.
        Properties properties = ConnectionFactoryUtils.buildConnectionProperties(
                connectionProperties(Map.of("BrokerURL", "tcp://other:61616", "nonBlockingRedelivery", "true")));
        assertFalse(properties.containsKey("BrokerURL"));
        assertEquals(properties.getProperty("nonBlockingRedelivery"), "true");

        ConnectionConfig config = new ConnectionConfig(null, null, "client", null, false, true, null, null,
                connectionProperties(Map.of("BrokerURL", "tcp://other:61616")));
        assertEquals(ConnectionFactoryUtils.createConnectionFactory(URL, config).getBrokerURL(), URL);
    }

    @SuppressWarnings("unchecked")
    private static BMap<BString, BString> connectionProperties(Map<String, String> entries) {
        BMap<BString, BString> map = (BMap<BString, BString>) (BMap<?, ?>) ValueCreator.createMapValue(
                TypeCreator.createMapType(PredefinedTypes.TYPE_STRING));
        entries.forEach((key, value) -> map.put(StringUtils.fromString(key), StringUtils.fromString(value)));
        return map;
    }
}
