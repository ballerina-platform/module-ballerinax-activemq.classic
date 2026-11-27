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

/**
 * The parts of a listener service's configuration that its handler calls are tagged with.
 *
 * @param destinationName the queue or topic name of the service
 * @param destinationKind {@code queue} or {@code topic}
 * @param subscriberName  the durable subscription's name, or null
 * @param autoAcknowledge whether the session acknowledges messages itself (auto or dups-ok mode)
 * @since 0.1.0
 */
public record ObservedService(String destinationName, String destinationKind, String subscriberName,
                              boolean autoAcknowledge) {
}
