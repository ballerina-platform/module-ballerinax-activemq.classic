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
 * Tag keys and values of the Observability Standard for Event Integrations, as the ActiveMQ connector uses them.
 *
 * @since 0.1.0
 */
public final class ActiveMQObservabilityConstants {

    static final String CONNECTOR_NAME = "activemq.classic";

    // Universal and identity tags.
    static final String TAG_ERROR_TYPE = "error.type";
    static final String TAG_SERVER_ADDRESS = "server.address";
    static final String TAG_SERVER_PORT = "server.port";
    static final String TAG_MODULE = "module";
    static final String TAG_PROTOCOL = "protocol";
    static final String TAG_TYPE = "type";
    static final String TAG_DIRECTION = "direction";
    // The local hostname, on the runtime's handler and client call contexts only.
    static final String TAG_HOST = "host";

    // Destination tags.
    static final String TAG_DESTINATION_TEMPLATE = "destination.template";
    static final String TAG_DESTINATION_KIND = "destination.kind";
    static final String TAG_DESTINATION_NAME = "destination.name";
    static final String TAG_CONSUMER_GROUP = "consumer.group";
    // ActiveMQ has no partitions, so it is always none: every event_* metric carries the standard's keys.
    static final String TAG_DESTINATION_PARTITION = "destination.partition";

    // Classification tags.
    static final String TAG_EVENT_STAGE = "event.stage";
    static final String TAG_EVENT_OUTCOME = "event.outcome";
    static final String TAG_EVENT_OUTCOME_REASON = "event.outcome_reason";
    static final String TAG_HANDLER_NAME = "handler.name";
    static final String TAG_EVENT_TYPE = "event.type";
    static final String TAG_EVENT_BACKFILL = "event.backfill";
    static final String TAG_INPROGRESS_KIND = "inprogress.kind";
    static final String TAG_LINK_KIND = "link.kind";
    static final String TAG_OPERATION_TYPE = "operation.type";

    // Event-scoped tags: on spans only, never on metrics.
    static final String TAG_EVENT_ID = "event.id";
    static final String TAG_EVENT_CORRELATION_ID = "event.correlation_id";
    static final String TAG_EVENT_SIZE = "event.size";
    static final String TAG_EVENT_KEY = "event.key";
    static final String TAG_EVENT_CREATED = "event.created";
    static final String TAG_EVENT_REDELIVERY_COUNT = "event.redelivery_count";
    // The number of messages one acknowledge, commit or rollback settled.
    static final String TAG_EVENT_BATCH_SIZE = "event.batch_size";

    // The value of a tag that has nothing to report, so that every series of a metric has the same keys.
    public static final String NONE = "none";

    static final String MODULE_ORG = "ballerinax";
    static final String MODULE_ACTIVEMQ = "activemq.classic";
    static final String PROTOCOL_JMS = "jms";
    public static final String TYPE_CLIENT = "client";
    public static final String TYPE_LISTENER = "listener";
    static final String DIRECTION_INBOUND = "inbound";
    static final String DIRECTION_OUTBOUND = "outbound";

    public static final String DESTINATION_KIND_QUEUE = "queue";
    public static final String DESTINATION_KIND_TOPIC = "topic";
    static final String TEMPORARY_QUEUE = "temporary_queue";
    static final String TEMPORARY_TOPIC = "temporary_topic";
    // ActiveMQ's default virtual topic naming: consumers read Consumer.<group>.VirtualTopic.<name>.
    static final String VIRTUAL_TOPIC_CONSUMER_PREFIX = "Consumer.";
    static final String VIRTUAL_TOPIC_PREFIX = "VirtualTopic.";

    // The type of the classic:Error the connector returns, as for a failed acknowledge or commit.
    static final String ERROR_TYPE_ERROR = "Error";
    static final String ERROR_TYPE_OTHER = "_OTHER";

    static final String EVENT_TYPE_MESSAGE = "message";

    static final String INPROGRESS_BUFFERED = "buffered";
    static final String INPROGRESS_INFLIGHT = "inflight";
    static final String LINK_CONNECTION = "connection";
    static final String OPERATION_RECONNECT = "reconnect";

    static final String STAGE_RECEIVED = "received";
    static final String STAGE_PUBLISHED = "published";
    static final String STAGE_SETTLED = "settled";

    static final String OUTCOME_SUCCESS = "success";
    static final String OUTCOME_FAILURE = "failure";
    static final String OUTCOME_ACCEPTED = "accepted";
    static final String OUTCOME_RELEASED = "released";
    // AMQP 1.0's terminal outcome for a message the consumer gave up on: the broker dead-letters it, or drops a
    // non-persistent one, so the connector reports it as rejected rather than claiming where it went.
    static final String OUTCOME_REJECTED = "rejected";

    public static final String REASON_VALIDATION_FAILED = "validation_failed";
    static final String REASON_ACK_FAILED = "ack_failed";
    static final String REASON_COMMIT_FAILED = "commit_failed";
    static final String REASON_REDELIVERY_EXHAUSTED = "redelivery_exhausted";

    // The span event of a message settled without a call of its own, or one of several settled by one call.
    static final String SPAN_EVENT_SETTLED = "settled";

    // The connector's span for a transaction block's commit or rollback: <org>/<module>/Transaction:<action>.
    static final String OBJECT_TRANSACTION = "Transaction";
    static final String ACTION_COMMIT = "commit";
    static final String ACTION_ROLLBACK = "rollback";
    // The outcome of a transaction span: what happened to the transaction, not to each of its messages.
    static final String OUTCOME_COMMITTED = "committed";
    static final String OUTCOME_ROLLED_BACK = "rolled_back";

    // JMS-defined properties the tags are read from.
    static final String JMSX_GROUP_ID = "JMSXGroupID";
    static final String JMSX_DELIVERY_COUNT = "JMSXDeliveryCount";

    // W3C Trace Context fields, carried as JMS string properties.
    static final String TRACEPARENT = "traceparent";
    static final String TRACESTATE = "tracestate";
    static final String BAGGAGE = "baggage";

    // The counters of the Observability Standard for Event Integrations, section 1.1.
    static final String METRIC_EVENT_TOTAL = "event_total";
    static final String METRIC_EVENT_TOTAL_DESCRIPTION = "Events that finished a stage, by stage and outcome";
    static final String METRIC_BYTES_TRANSFERRED = "event_bytes_transferred_total";
    static final String METRIC_BYTES_TRANSFERRED_DESCRIPTION = "Payload bytes moved, by direction";
    // Its gauges, section 1.3, and the distribution of section 1.2 that ActiveMQ uses.
    static final String METRIC_INPROGRESS = "event_inprogress";
    static final String METRIC_INPROGRESS_DESCRIPTION = "Events taken from the broker and not yet finished";
    static final String METRIC_LINKS_ACTIVE = "event_links_active";
    static final String METRIC_LINKS_ACTIVE_DESCRIPTION = "Links to the broker that are up";
    static final String METRIC_DATABINDING_DURATION = "event_databinding_duration_seconds";
    static final String METRIC_DATABINDING_DURATION_DESCRIPTION = "Time to bind a payload to the handler's type";
    static final String METRIC_OPERATION_DURATION = "event_internal_operation_duration_seconds";
    static final String METRIC_OPERATION_DURATION_DESCRIPTION = "Time taken by operations the connector runs itself";

    static final int MAX_SPAN_LINKS = 128;
    static final int MAX_TRACKED_DELIVERIES = 10000;

    private ActiveMQObservabilityConstants() {
    }
}
