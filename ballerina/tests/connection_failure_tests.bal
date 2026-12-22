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

import ballerina/io;
import ballerina/jballerina.java;
import ballerina/test;

// What the connector does when its connection to the broker is lost. The connector connects through a proxy, so that a
// test can cut its connection while the broker, which the other tests use, keeps running.

const int BROKER_PORT = 61616;

isolated function startProxy(int brokerPort) returns int|error = @java:Method {
    'class: "io.ballerina.lib.activemq.util.TestBrokerProxy"
} external;

isolated function cutConnections(int port) returns error? = @java:Method {
    'class: "io.ballerina.lib.activemq.util.TestBrokerProxy"
} external;

isolated function stopProxy(int port) returns error? = @java:Method {
    'class: "io.ballerina.lib.activemq.util.TestBrokerProxy"
} external;

isolated function areMetricsRecorded() returns boolean = @java:Method {
    'class: "io.ballerina.lib.activemq.util.TestMetrics"
} external;

isolated function hasMetric(string name, string key, string value) returns boolean = @java:Method {
    'class: "io.ballerina.lib.activemq.util.TestMetrics"
} external;

isolated function proxyUrl(int port) returns string => string `tcp://localhost:${port}`;

isolated function failoverProxyUrl(int port, string options) returns string =>
    string `failover:(tcp://localhost:${port})?initialReconnectDelay=100&maxReconnectDelay=100${options}`;

type Closeable MessageConsumer|MessageProducer|Listener;

// Runs `body` with a new proxy. Then closes what `body` added to `opened` and stops the proxy, also when `body` failed.
function withProxy(function (int port, Closeable[] opened) returns error? body) returns error? {
    int port = check startProxy(BROKER_PORT);
    Closeable[] opened = [];
    error? result = trap body(port, opened);
    foreach Closeable item in opened {
        Error? closed = ();
        if item is Listener {
            closed = item.gracefulStop();
        } else if item is MessageConsumer {
            closed = item->close();
        } else if item is MessageProducer {
            closed = item->close();
        }
        if closed is Error {
            // Closing on a lost connection may fail. The tests check what is left on the broker instead.
            io:println("Cleanup after a connection failure test: ", closed.message());
        }
    }
    error? stopped = stopProxy(port);
    return result is error ? result : stopped;
}

// Checked only when the run records metrics, so that the tests also pass without observability.
isolated function assertReconnectTimed(string errorType) {
    if areMetricsRecorded() {
        test:assertTrue(waitUntil(isolated function () returns boolean =>
                hasMetric("event_internal_operation_duration_seconds", "error.type", errorType)),
                "the reconnect should be timed with error type " + errorType);
    }
}

@test:Config {
    groups: ["integration", "connection-failure"]
}
function testFailoverConsumerGetsUnacknowledgedMessageAgainAfterReconnect() returns error? {
    string queueName = "it.failure.failover.queue";
    check drainQueue(queueName);
    check withProxy(function (int port, Closeable[] opened) returns error? {
        MessageConsumer consumer = check new (failoverProxyUrl(port, ""),
            username = username, password = password, destination = {queueName}, ackMode = CLIENT_ACKNOWLEDGE);
        opened.push(consumer);
        check sendToQueue(BROKER_URL, queueName, "unacknowledged");
        TextMessage? first = check consumer->receive(5000);
        test:assertEquals(first?.payload, "unacknowledged");

        check cutConnections(port);
        TextMessage? again = check consumer->receive(10000);
        test:assertEquals(again?.payload, "unacknowledged", "the broker should deliver the message again");
        if again is TextMessage {
            check consumer->acknowledge(again);
        }
        check consumer->close();
    });

    test:assertEquals(check receiveTexts(queueName), [], "the acknowledge after the reconnect should settle it");
    assertReconnectTimed("none");
}

@test:Config {
    groups: ["integration", "connection-failure"]
}
function testSendFailsOnceFailoverGivesUp() returns error? {
    check withProxy(function (int port, Closeable[] opened) returns error? {
        MessageProducer producer = check new (failoverProxyUrl(port, "&maxReconnectAttempts=2"),
            username = username, password = password);
        opened.push(producer);
        check producer->send("before the failure", {queueName: "it.failure.giveup.queue"});

        check stopProxy(port);
        Error? result = producer->send("after the failure", {queueName: "it.failure.giveup.queue"});
        test:assertTrue(result is Error, "a send should fail once the failover has used up its attempts");
        assertReconnectTimed("_OTHER");
        Error? closed = producer->close();
        if closed is Error {
            test:assertTrue(closed.message().startsWith("Failed to close producer"), closed.message());
        }
    });
    check drainQueue("it.failure.giveup.queue");
}

@test:Config {
    groups: ["integration", "connection-failure"]
}
function testConsumerCommitFailsOnLostConnection() returns error? {
    string queueName = "it.failure.commit.queue";
    check drainQueue(queueName);
    check withProxy(function (int port, Closeable[] opened) returns error? {
        MessageConsumer consumer = check new (proxyUrl(port),
            username = username, password = password, destination = {queueName}, ackMode = SESSION_TRANSACTED);
        opened.push(consumer);
        check sendToQueue(BROKER_URL, queueName, "not committed");
        TextMessage? received = check consumer->receive(5000);
        test:assertEquals(received?.payload, "not committed");

        check stopProxy(port);
        Error? committed = consumer->'commit();
        test:assertTrue(committed is Error, "a commit the broker didn't get should fail");
        Error? rolledBack = consumer->'rollback();
        test:assertTrue(rolledBack is Error, "a rollback should fail on the lost connection too");
    });

    test:assertEquals(check receiveTexts(queueName), ["not committed"], "the message should stay on the queue");
}

@test:Config {
    groups: ["integration", "connection-failure"]
}
function testTransactionBlockFailsOnLostConnection() returns error? {
    string queueName = "it.failure.block.queue";
    check drainQueue(queueName);
    check withProxy(function (int port, Closeable[] opened) returns error? {
        MessageConsumer consumer = check new (proxyUrl(port),
            username = username, password = password, destination = {queueName}, ackMode = SESSION_TRANSACTED);
        opened.push(consumer);
        check sendToQueue(BROKER_URL, queueName, "not committed");

        boolean commitReached = false;
        error? result = ();
        do {
            transaction {
                TextMessage? received = check consumer->receive(5000);
                test:assertEquals(received?.payload, "not committed");
                check stopProxy(port);
                commitReached = true;
                check commit;
            }
        } on fail error e {
            result = e;
        }
        if !commitReached {
            return result;
        }
        test:assertTrue(result is error, "the block should fail when its session can't commit");
    });

    test:assertEquals(check receiveTexts(queueName), ["not committed"], "the message should stay on the queue");
}

isolated int lostAckPort = 0;
isolated boolean lostAckReached = false;
isolated string? lostAckOnError = ();

@test:Config {
    groups: ["integration", "connection-failure"]
}
function testMessageIsKeptWhenConnectionIsLostBeforeAcknowledge() returns error? {
    string queueName = "it.failure.caller.ack.queue";
    check drainQueue(queueName);
    Service svc = @ServiceConfig {
        queueName: "it.failure.caller.ack.queue",
        sessionAckMode: CLIENT_ACKNOWLEDGE
    } service object {
        remote function onMessage(Message message, Caller caller) returns error? {
            lock {
                check stopProxy(lostAckPort);
            }
            lock {
                lostAckReached = true;
            }
            // This may succeed: ActiveMQ can have dropped what the session received by now, and then it has nothing to
            // acknowledge. The broker keeps the message either way.
            check caller->acknowledge(message);
            return error("the connection was lost");
        }

        remote function onError(Error err) returns error? {
            lock {
                lostAckOnError = err.message();
            }
        }
    };
    check withProxy(function (int port, Closeable[] opened) returns error? {
        lock {
            lostAckPort = port;
        }
        Listener lostListener = check new (proxyUrl(port), username = username, password = password);
        opened.push(lostListener);
        check lostListener.attach(svc);
        check lostListener.'start();
        check sendToQueue(BROKER_URL, queueName, "not acknowledged");
        test:assertTrue(waitUntil(isolated function () returns boolean {
            lock {
                return lostAckOnError !is ();
            }
        }), "the error onMessage returns should reach onError");
    });

    lock {
        test:assertTrue(lostAckReached, "the connection should be lost before the acknowledge");
    }
    test:assertEquals(check receiveTexts(queueName), ["not acknowledged"], "the message should stay on the queue");
}

isolated int lostCommitPort = 0;
isolated string? lostCommitError = ();
isolated string? lostRollbackError = ();
isolated string? lostCommitOnError = ();

@test:Config {
    groups: ["integration", "connection-failure"]
}
function testCallerCommitFailsOnLostConnection() returns error? {
    string queueName = "it.failure.caller.commit.queue";
    check drainQueue(queueName);
    Service svc = @ServiceConfig {
        queueName: "it.failure.caller.commit.queue",
        sessionAckMode: SESSION_TRANSACTED
    } service object {
        remote function onMessage(Message message, Caller caller) returns error? {
            lock {
                check stopProxy(lostCommitPort);
            }
            _ = message;
            Error? committed = caller->'commit();
            Error? rolledBack = caller->'rollback();
            lock {
                lostCommitError = committed is Error ? committed.message() : ();
            }
            lock {
                lostRollbackError = rolledBack is Error ? rolledBack.message() : ();
            }
            return committed;
        }

        remote function onError(Error err) returns error? {
            lock {
                lostCommitOnError = err.message();
            }
        }
    };
    check withProxy(function (int port, Closeable[] opened) returns error? {
        lock {
            lostCommitPort = port;
        }
        Listener lostListener = check new (proxyUrl(port), username = username, password = password);
        opened.push(lostListener);
        check lostListener.attach(svc);
        check lostListener.'start();
        check sendToQueue(BROKER_URL, queueName, "not committed");
        test:assertTrue(waitUntil(isolated function () returns boolean {
            lock {
                return lostCommitOnError !is ();
            }
        }), "the error onMessage returns should reach onError");
    });

    lock {
        test:assertTrue((lostCommitError ?: "").startsWith("Error while committing the transaction"),
                lostCommitError ?: "the commit should fail");
    }
    lock {
        test:assertTrue((lostRollbackError ?: "").startsWith("Error while rolling back the transaction"),
                lostRollbackError ?: "the rollback should fail");
    }
    test:assertEquals(check receiveTexts(queueName), ["not committed"], "the message should stay on the queue");
}

isolated string? crossAckResult = ();

@test:Config {
    groups: ["integration", "ack"]
}
function testCallerAndConsumerAcknowledgeEachOthersMessages() returns error? {
    check drainQueue("it.crossack.listener.queue");
    check drainQueue("it.crossack.consumer.queue");
    check sendToQueue(BROKER_URL, "it.crossack.consumer.queue", "pulled");
    check sendToQueue(BROKER_URL, "it.crossack.listener.queue", "delivered");
    Service svc = @ServiceConfig {
        queueName: "it.crossack.listener.queue",
        sessionAckMode: CLIENT_ACKNOWLEDGE
    } service object {
        remote function onMessage(Message message, Caller caller) returns error? {
            MessageConsumer consumer = check new (BROKER_URL,
                destination = {queueName: "it.crossack.consumer.queue"}, ackMode = CLIENT_ACKNOWLEDGE);
            string result = "acknowledged";
            do {
                Message? pulled = check consumer->receive(5000);
                if pulled is Message {
                    check caller->acknowledge(pulled);
                    check consumer->acknowledge(message);
                } else {
                    result = "nothing was pulled";
                }
            } on fail error e {
                result = e.message();
            }
            Error? closed = consumer->close();
            lock {
                crossAckResult = result;
            }
            return closed;
        }
    };
    Listener crossListener = check startService(svc);
    check stopWhen(crossListener, isolated function () returns boolean {
        lock {
            return crossAckResult !is ();
        }
    });

    lock {
        test:assertEquals(crossAckResult, "acknowledged");
    }
    test:assertEquals(check receiveTexts("it.crossack.consumer.queue"), [], "the Caller should settle it");
    test:assertEquals(check receiveTexts("it.crossack.listener.queue"), [], "the consumer should settle it");
}
