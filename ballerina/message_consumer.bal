// Copyright (c) 2026, WSO2 LLC. (http://www.wso2.com)
//
// WSO2 LLC. licenses this file to you under the Apache License,
// Version 2.0 (the "License"); you may not use this file except
// in compliance with the License.
// You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

import ballerina/jballerina.java;

# Represents an ActiveMQ message consumer for receiving messages from a fixed queue or topic.
public isolated client class MessageConsumer {

    # Initializes the ActiveMQ message consumer with the specified broker URL and configurations.
    #
    # ```ballerina
    # classic:MessageConsumer consumer = check new ("tcp://localhost:61616",
    #     username = "admin",
    #     password = "admin",
    #     destination = {queueName: "orders.queue"}
    # );
    # ```
    #
    # + url - The URL of the ActiveMQ broker. Supported formats:
    #         - TCP: `"tcp://localhost:61616"`
    #         - SSL: `"ssl://localhost:61617"`
    #         - Failover: `"failover:(tcp://host1:61616,tcp://host2:61616)"`
    # + configurations - The consumer configurations including authentication, SSL, policies,
    #                    acknowledgement mode, and the destination to consume from
    # + return - `classic:Error` if the initialization fails, `()` otherwise
    public isolated function init(string url, *ConsumerConfiguration configurations) returns Error? {
        check validateConnectionConfigurations(configurations);
        return self.initConsumer(url, configurations);
    }

    isolated function initConsumer(string url, ConsumerConfiguration configurations) returns Error? = @java:Method {
        name: "init",
        'class: "io.ballerina.lib.activemq.consumer.Actions"
    } external;

    # Receives a message from the configured destination, waiting up to `timeoutMs` milliseconds.
    # Returns `()` if no message arrives within the timeout. Inside a `transaction` block,
    # a consumer with `ackMode: SESSION_TRANSACTED` joins the block.
    #
    # ActiveMQ limitation: with `ackMode: AUTO_ACKNOWLEDGE`, the default, or `DUPS_OK_ACKNOWLEDGE`, the
    # ActiveMQ client acknowledges the message before this method returns it. If the payload can't be
    # converted, or processing fails later, the message is lost.
    #
    # With `SESSION_TRANSACTED` or `CLIENT_ACKNOWLEDGE`, call `rollback` or `recover` after any failure,
    # including an error this method returns. The message is then redelivered, and dead-lettered once its
    # redeliveries run out.
    #
    # ```ballerina
    # classic:Message? msg = check consumer->receive(5000);
    # record {|*classic:Message; string payload;|}? typedMsg = check consumer->receive(5000);
    # ```
    #
    # + timeoutMs - Maximum time in milliseconds to wait. `0` waits indefinitely; use
    #               `receiveNoWait` to return immediately. Must not be negative
    # + T - Optional type description of the expected message shape. The `payload` field's
    #       declared type in `T` determines how the received message body is converted; leave
    #       unset to get the JMS-message-appropriate default representation
    # + return - The received message (as `T`), `()` on timeout, or `classic:Error` on failure,
    #            if the payload cannot be converted to the requested type, or if the consumer is
    #            in use elsewhere
    isolated remote function receive(int timeoutMs = 5000,
            typedesc<Message> T = <>) returns T|Error? = @java:Method {
        'class: "io.ballerina.lib.activemq.consumer.Actions"
    } external;

    # Receives a message from the configured destination if one is immediately available, without
    # waiting. Returns `()` if no message is currently available. Joins a
    # `transaction` block, and acknowledges the message, like `receive`.
    #
    # ```ballerina
    # classic:Message? msg = check consumer->receiveNoWait();
    # record {|*classic:Message; string payload;|}? typedMsg = check consumer->receiveNoWait();
    # ```
    #
    # + T - Optional type description of the expected message shape. The `payload` field's
    #       declared type in `T` determines how the received message body is converted; leave
    #       unset to get the JMS-message-appropriate default representation
    # + return - The received message (as `T`), `()` if none is available, or `classic:Error` on
    #            failure, if the payload cannot be converted to the requested type, or if the
    #            consumer is in use elsewhere
    isolated remote function receiveNoWait(typedesc<Message> T = <>) returns T|Error? = @java:Method {
        'class: "io.ballerina.lib.activemq.consumer.Actions"
    } external;

    # Acknowledges a received message. With `ackMode: CLIENT_ACKNOWLEDGE`, this acknowledges every
    # message the consumer has received so far, including one whose processing failed. To have that one
    # redelivered, call `recover` first.
    #
    # ```ballerina
    # classic:Message? msg = check consumer->receive(5000);
    # if msg is classic:Message {
    #     check consumer->acknowledge(msg);
    # }
    # ```
    #
    # Inside a `transaction` block, a consumer with `ackMode: SESSION_TRANSACTED` joins the block.
    # Commit acknowledges every message the consumer has received, and rollback hands them back for
    # redelivery according to the configured redelivery policy.
    #
    # ```ballerina
    # transaction {
    #     classic:Message? msg = check consumer->receive(5000);
    #     if msg is classic:Message {
    #         check consumer->acknowledge(msg);
    #     }
    #     check commit;
    # }
    # ```
    #
    # + message - The message to acknowledge
    # + return - `classic:Error` if it fails. Inside a `transaction` block, also if the consumer isn't
    #            transacted, if another consumer received the message, or if the consumer is in use
    #            elsewhere, `()` otherwise
    isolated remote function acknowledge(Message message) returns Error? = @java:Method {
        'class: "io.ballerina.lib.activemq.consumer.Actions"
    } external;

    # Commits all messages received since the last commit or rollback. Only valid when the
    # consumer is configured with `ackMode: SESSION_TRANSACTED`. Not allowed inside a
    # `transaction` block, or while one is using the consumer.
    #
    # ```ballerina
    # check consumer->'commit();
    # ```
    #
    # + return - `classic:Error` if the commit fails or isn't allowed, `()` otherwise
    isolated remote function 'commit() returns Error? = @java:Method {
        'class: "io.ballerina.lib.activemq.consumer.Actions"
    } external;

    # Rolls back all messages received since the last commit, making them available for
    # redelivery. Only valid when the consumer is configured with `ackMode: SESSION_TRANSACTED`.
    # Not allowed inside a `transaction` block, or while one is using the consumer.
    #
    # ```ballerina
    # check consumer->'rollback();
    # ```
    #
    # + return - `classic:Error` if the rollback fails or isn't allowed, `()` otherwise
    isolated remote function 'rollback() returns Error? = @java:Method {
        'class: "io.ballerina.lib.activemq.consumer.Actions"
    } external;

    # Hands back every message the consumer has received and not acknowledged, so that `receive` returns
    # them again according to the configured redelivery policy. They share one outcome: once the message
    # received last has used up its redeliveries, they are all dead-lettered. Call it when processing a
    # message fails, or when `receive` returns an error, before the next `acknowledge`. Without it, an
    # unacknowledged message is only redelivered after the consumer closes or loses its connection, and is
    # never dead-lettered for failing. Only valid when the consumer is configured with
    # `ackMode: CLIENT_ACKNOWLEDGE`.
    #
    # ```ballerina
    # check consumer->recover();
    # ```
    #
    # + return - `classic:Error` if the recover fails or isn't allowed, `()` otherwise
    isolated remote function recover() returns Error? = @java:Method {
        'class: "io.ballerina.lib.activemq.consumer.Actions"
    } external;

    # Closes the consumer and its underlying JMS connection.
    #
    # ```ballerina
    # check consumer->close();
    # ```
    #
    # + return - `classic:Error` if closing fails, `()` otherwise
    isolated remote function close() returns Error? = @java:Method {
        'class: "io.ballerina.lib.activemq.consumer.Actions"
    } external;
}
