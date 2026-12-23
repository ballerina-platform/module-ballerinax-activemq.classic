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

import ballerina/lang.runtime;
import ballerina/test;

isolated int itAckAutoCount = 0;
isolated int itAckClientCount = 0;
isolated int itAckRecoverFirstCount = 0;
isolated int itAckRecoverSecondCount = 0;
isolated int itAckDupsOkCount = 0;

@test:Config {
    groups: ["integration", "ack"]
}
function testItAckAutoAcknowledge() returns error? {
    check drainQueue("it.ack.auto.queue");
    lock {
        itAckAutoCount = 0;
    }
    Listener ackAutoListener = check new (brokerUrl, username = username, password = password);
    Service autoSvc = @ServiceConfig {
        queueName: "it.ack.auto.queue",
        sessionAckMode: AUTO_ACKNOWLEDGE
    } service object {
        remote function onMessage(Message message) returns error? {
            lock {
                itAckAutoCount += 1;
            }
        }
    };
    check ackAutoListener.attach(autoSvc, "it-ack-auto-svc");
    check ackAutoListener.'start();

    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    check prod->send("auto-ack message".toBytes(), {queueName: "it.ack.auto.queue"});
    check prod->close();

    runtime:sleep(5);

    lock {
        test:assertEquals(itAckAutoCount, 1,
            "message should be delivered exactly once with AUTO_ACKNOWLEDGE");
    }
    check ackAutoListener.gracefulStop();
}

@test:Config {
    groups: ["integration", "ack"]
}
function testItAckClientAcknowledgeExplicit() returns error? {
    check drainQueue("it.ack.client.queue");
    lock {
        itAckClientCount = 0;
    }
    Listener ackClientListener = check new (brokerUrl, username = username, password = password);
    Service clientAckSvc = @ServiceConfig {
        queueName: "it.ack.client.queue",
        sessionAckMode: CLIENT_ACKNOWLEDGE
    } service object {
        remote function onMessage(Message message, Caller caller) returns error? {
            lock {
                itAckClientCount += 1;
            }
            check caller->acknowledge(message);
        }
    };
    check ackClientListener.attach(clientAckSvc, "it-ack-client-svc");
    check ackClientListener.'start();

    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    check prod->send("client-ack message".toBytes(), {queueName: "it.ack.client.queue"});
    check prod->close();

    runtime:sleep(5);

    lock {
        test:assertEquals(itAckClientCount, 1,
            "message should be delivered exactly once after explicit acknowledge");
    }
    check ackClientListener.gracefulStop();
}

@test:Config {
    groups: ["integration", "ack"]
}
function testItAckClientAcknowledgeRecover() returns error? {
    check drainQueue("it.ack.recover.queue");
    lock { itAckRecoverFirstCount = 0; }
    lock { itAckRecoverSecondCount = 0; }

    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    check prod->send("recover test".toBytes(), {queueName: "it.ack.recover.queue"});
    check prod->close();

    Listener listener1 = check new (brokerUrl, username = username, password = password);
    Service noAckSvc = @ServiceConfig {
        queueName: "it.ack.recover.queue",
        sessionAckMode: CLIENT_ACKNOWLEDGE
    } service object {
        remote function onMessage(Message message, Caller caller) returns error? {
            lock {
                itAckRecoverFirstCount += 1;
            }
        }
    };
    check listener1.attach(noAckSvc, "it-ack-no-ack-svc");
    check listener1.'start();
    runtime:sleep(5);

    lock {
        test:assertEquals(itAckRecoverFirstCount, 1,
            "listener 1 should receive the message");
    }

    check listener1.immediateStop();
    runtime:sleep(3);

    Listener listener2 = check new (brokerUrl, username = username, password = password);
    Service redeliverSvc = @ServiceConfig {
        queueName: "it.ack.recover.queue",
        sessionAckMode: CLIENT_ACKNOWLEDGE
    } service object {
        remote function onMessage(Message message, Caller caller) returns error? {
            lock {
                itAckRecoverSecondCount += 1;
            }
            check caller->acknowledge(message);
        }
    };
    check listener2.attach(redeliverSvc, "it-ack-redeliver-svc");
    check listener2.'start();
    runtime:sleep(6);

    lock {
        test:assertTrue(itAckRecoverSecondCount >= 1,
            "message should be redelivered to listener 2 after listener 1 closed without acking");
    }
    check listener2.gracefulStop();
}

@test:Config {
    groups: ["integration", "ack"]
}
function testItAckDupsOkAcknowledge() returns error? {
    check drainQueue("it.ack.dups.queue");
    lock {
        itAckDupsOkCount = 0;
    }
    Listener dupsOkListener = check new (brokerUrl, username = username, password = password);
    Service dupsOkSvc = @ServiceConfig {
        queueName: "it.ack.dups.queue",
        sessionAckMode: DUPS_OK_ACKNOWLEDGE
    } service object {
        remote function onMessage(Message message) returns error? {
            lock {
                itAckDupsOkCount += 1;
            }
        }
    };
    check dupsOkListener.attach(dupsOkSvc, "it-ack-dups-svc");
    check dupsOkListener.'start();

    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    check prod->send("dups-ok message".toBytes(), {queueName: "it.ack.dups.queue"});
    check prod->close();

    runtime:sleep(5);

    lock {
        test:assertTrue(itAckDupsOkCount >= 1,
            "message should be received with DUPS_OK_ACKNOWLEDGE without error");
    }
    check dupsOkListener.gracefulStop();
}

isolated int itAckClientBindFailGoodCount = 0;
isolated int itAckClientBindFailErrorCount = 0;
isolated int itAckTxBindFailGoodCount = 0;
isolated int itAckTxBindFailErrorCount = 0;

// Polls `condition` until it holds or the timeout passes. Returns whether it held.
isolated function waitUntil(isolated function () returns boolean condition, decimal timeoutSeconds = 15)
        returns boolean {
    decimal waited = 0;
    while !condition() {
        if waited >= timeoutSeconds {
            return false;
        }
        runtime:sleep(0.25d);
        waited += 0.25d;
    }
    return true;
}

isolated function waitForCounts(isolated function () returns [int, int] readCounts,
        int expectedGood, int expectedError, decimal timeoutSeconds = 15) {
    _ = waitUntil(isolated function () returns boolean {
        [int, int] [good, errs] = readCounts();
        return good >= expectedGood && errs >= expectedError;
    }, timeoutSeconds);
}

// A message that fails data binding never reaches onMessage, so the service has no Caller to roll it
// back with. The connector hands it back instead, so it is redelivered and dead-lettered like in
// AUTO_ACKNOWLEDGE rather than being removed by the next message's acknowledge or commit.
@test:Config {
    groups: ["integration", "ack"]
}
function testItAckClientAcknowledgeBindingFailureIsDeadLettered() returns error? {
    string queueName = "it.ack.client.bindfail.queue";
    string testTag = "it-ack-client-bindfail";
    check drainQueue(queueName);
    check drainDeadLetters(testTag);
    lock { itAckClientBindFailGoodCount = 0; }
    lock { itAckClientBindFailErrorCount = 0; }

    Listener bindFailListener = check new (brokerUrl, username = username, password = password);
    Service clientAckSvc = @ServiceConfig {
        queueName: "it.ack.client.bindfail.queue",
        sessionAckMode: CLIENT_ACKNOWLEDGE,
        redeliveryPolicy: {maximumRedeliveries: 2, initialRedeliveryDelay: 500, redeliveryDelay: 500}
    } service object {
        remote function onMessage(record {|*Message; string payload;|} message, Caller caller) returns error? {
            lock { itAckClientBindFailGoodCount += 1; }
            check caller->acknowledge(message);
        }

        remote function onError(Error err) returns error? {
            if err.message().startsWith("Data binding failed") {
                lock { itAckClientBindFailErrorCount += 1; }
            }
        }
    };
    check bindFailListener.attach(clientAckSvc, "it-ack-client-bindfail-svc");
    check bindFailListener.'start();

    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    check prod->send("binding fails".toBytes(), {queueName}, properties = {"testTag": testTag});
    check prod->send("binding succeeds", {queueName});
    check prod->close();

    waitForCounts(isolated function () returns [int, int] {
        int good;
        int errs;
        lock { good = itAckClientBindFailGoodCount; }
        lock { errs = itAckClientBindFailErrorCount; }
        return [good, errs];
    }, 1, 3);
    check bindFailListener.gracefulStop();

    lock {
        test:assertEquals(itAckClientBindFailGoodCount, 1, "the bindable message should reach onMessage once");
    }
    lock {
        test:assertEquals(itAckClientBindFailErrorCount, 3,
            "the failed message should be delivered 1 + maximumRedeliveries times");
    }
    test:assertTrue(check isDeadLettered(testTag),
        "a message that failed data binding should be moved to ActiveMQ.DLQ, not acknowledged");
}

@test:Config {
    groups: ["integration", "ack"]
}
function testItAckSessionTransactedBindingFailureIsDeadLettered() returns error? {
    string queueName = "it.ack.tx.bindfail.queue";
    string testTag = "it-ack-tx-bindfail";
    check drainQueue(queueName);
    check drainDeadLetters(testTag);
    lock { itAckTxBindFailGoodCount = 0; }
    lock { itAckTxBindFailErrorCount = 0; }

    Listener bindFailListener = check new (brokerUrl, username = username, password = password);
    Service transactedSvc = @ServiceConfig {
        queueName: "it.ack.tx.bindfail.queue",
        sessionAckMode: SESSION_TRANSACTED,
        redeliveryPolicy: {maximumRedeliveries: 2, initialRedeliveryDelay: 500, redeliveryDelay: 500}
    } service object {
        remote function onMessage(record {|*Message; string payload;|} message, Caller caller) returns error? {
            if message.payload == "binding succeeds" {
                lock { itAckTxBindFailGoodCount += 1; }
            }
            check caller->'commit();
        }

        remote function onError(Error err) returns error? {
            if err.message().startsWith("Data binding failed") {
                lock { itAckTxBindFailErrorCount += 1; }
            }
        }
    };
    check bindFailListener.attach(transactedSvc, "it-ack-tx-bindfail-svc");
    check bindFailListener.'start();

    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    check prod->send("binding fails".toBytes(), {queueName}, properties = {"testTag": testTag});
    check prod->send("binding succeeds", {queueName});
    check prod->close();

    waitForCounts(isolated function () returns [int, int] {
        int good;
        int errs;
        lock { good = itAckTxBindFailGoodCount; }
        lock { errs = itAckTxBindFailErrorCount; }
        return [good, errs];
    }, 1, 3);
    check bindFailListener.gracefulStop();

    lock {
        test:assertEquals(itAckTxBindFailGoodCount, 1, "the bindable message should reach onMessage once");
    }
    lock {
        test:assertEquals(itAckTxBindFailErrorCount, 3,
            "the failed message should be delivered 1 + maximumRedeliveries times");
    }
    test:assertTrue(check isDeadLettered(testTag),
        "a message that failed data binding should be moved to ActiveMQ.DLQ, not committed");
}

// Sends one message that a service's onMessage parameter can't hold, to a service that allows two redeliveries.
function assertBindingFailureIsDeadLettered(Service svc, string queueName, string testTag) returns error? {
    [int, int, boolean] [deliveries, onErrors, deadLettered] = check deliverToFailingService(svc, queueName, testTag,
        0, 3);
    test:assertEquals(deliveries, 0, "a message that can't be bound should not reach onMessage");
    test:assertEquals(onErrors, 3, "the binding failure should reach onError 1 + maximumRedeliveries times");
    test:assertTrue(deadLettered, "a message that can't be bound should be moved to ActiveMQ.DLQ");
}

isolated function countBindingFailureReported(string testTag, Error err) {
    if err.message().startsWith("Data binding failed") {
        countFailedHandlerDelivery(testTag + ":onError");
    }
}

@test:Config {
    groups: ["integration", "ack"]
}
function testItAckAutoBindingFailureIsDeadLettered() returns error? {
    Service svc = @ServiceConfig {
        queueName: "it.ack.auto.bindfail.queue",
        sessionAckMode: AUTO_ACKNOWLEDGE,
        redeliveryPolicy: {maximumRedeliveries: 2, initialRedeliveryDelay: 200, redeliveryDelay: 200}
    } service object {
        remote function onMessage(record {|*Message; int payload;|} message) returns error? {
            countFailedHandlerDelivery("it-ack-auto-bindfail");
            return error(string `the payload was bound as ${message.payload}`);
        }

        remote function onError(Error err) returns error? {
            countBindingFailureReported("it-ack-auto-bindfail", err);
        }
    };
    check assertBindingFailureIsDeadLettered(svc, "it.ack.auto.bindfail.queue", "it-ack-auto-bindfail");
}

@test:Config {
    groups: ["integration", "ack"]
}
function testItAckDupsOkBindingFailureIsDeadLettered() returns error? {
    Service svc = @ServiceConfig {
        queueName: "it.ack.dups.bindfail.queue",
        sessionAckMode: DUPS_OK_ACKNOWLEDGE,
        redeliveryPolicy: {maximumRedeliveries: 2, initialRedeliveryDelay: 200, redeliveryDelay: 200}
    } service object {
        remote function onMessage(record {|*Message; int payload;|} message) returns error? {
            countFailedHandlerDelivery("it-ack-dups-bindfail");
            return error(string `the payload was bound as ${message.payload}`);
        }

        remote function onError(Error err) returns error? {
            countBindingFailureReported("it-ack-dups-bindfail", err);
        }
    };
    check assertBindingFailureIsDeadLettered(svc, "it.ack.dups.bindfail.queue", "it-ack-dups-bindfail");
}

isolated int itAckPoisonErrorCount = 0;
isolated int itAckPoisonGoodCount = 0;

// ActiveMQ records the failure, including the consumer's redelivery policy, on a dead-lettered message as
// dlqDeliveryFailureCause. Matching both the policy and the class picks out this test's poison message.
const string POISON_DLQ_SELECTOR =
    "dlqDeliveryFailureCause LIKE '%maximumRedeliveries = 1,%Forbidden class java.util.ArrayList%'";

// When a message runs out of redeliveries, ActiveMQ sends the broker a poison ack carrying the failure. The
// broker must accept it even when the failure came from an ObjectMessage of an untrusted class, so the
// listener's connection survives and later messages are still delivered.
@test:Config {
    groups: ["integration", "ack"]
}
function testItAckUnreadableObjectMessageKeepsListenerConnection() returns error? {
    string queueName = "it.ack.poison.objmsg.queue";
    check drainQueue(queueName);
    while check takePoisonDeadLetter(500) {
    }
    lock { itAckPoisonErrorCount = 0; }
    lock { itAckPoisonGoodCount = 0; }

    Listener poisonListener = check new (brokerUrl, username = username, password = password);
    Service poisonSvc = @ServiceConfig {
        queueName: "it.ack.poison.objmsg.queue",
        redeliveryPolicy: {maximumRedeliveries: 1, initialRedeliveryDelay: 200, redeliveryDelay: 200}
    } service object {
        remote function onMessage(Message message) returns error? {
            if message.payload == "delivered after the poison ack".toBytes() {
                lock { itAckPoisonGoodCount += 1; }
            }
        }

        remote function onError(Error err) returns error? {
            if err.message().includes("Forbidden class java.util.ArrayList") {
                lock { itAckPoisonErrorCount += 1; }
            }
        }
    };
    check poisonListener.attach(poisonSvc, "it-ack-poison-objmsg-svc");
    check poisonListener.'start();

    check sendObjectMessageToQueue(brokerUrl, queueName, "unreadable-payload");
    waitForCounts(isolated function () returns [int, int] {
        int good;
        int errs;
        lock { good = itAckPoisonGoodCount; }
        lock { errs = itAckPoisonErrorCount; }
        return [good, errs];
    }, 0, 2);
    // The message reaches the DLQ only once the broker has processed the poison ack.
    test:assertTrue(check takePoisonDeadLetter(10000),
        "the unreadable message should be moved to ActiveMQ.DLQ once its redeliveries run out");

    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    check prod->send("delivered after the poison ack", {queueName});
    check prod->close();

    waitForCounts(isolated function () returns [int, int] {
        int good;
        int errs;
        lock { good = itAckPoisonGoodCount; }
        lock { errs = itAckPoisonErrorCount; }
        return [good, errs];
    }, 1, 2);
    check poisonListener.gracefulStop();

    lock {
        test:assertEquals(itAckPoisonErrorCount, 2,
            "the unreadable message should fail 1 + maximumRedeliveries times");
    }
    lock {
        test:assertEquals(itAckPoisonGoodCount, 1,
            "the listener's connection should survive the poison ack and deliver the next message");
    }
}

isolated map<int> itAckFailedHandlerCounts = {};

isolated function countFailedHandlerDelivery(string key) {
    lock {
        itAckFailedHandlerCounts[key] = (itAckFailedHandlerCounts[key] ?: 0) + 1;
    }
}

isolated function failedHandlerDeliveries(string key) returns int {
    lock {
        return itAckFailedHandlerCounts[key] ?: 0;
    }
}

const string INTENTIONAL_HANDLER_FAILURE = "intentional handler failure";

// The testTag property the failing message was sent with, or "" for any other message.
isolated function testTagOf(Message message) returns string {
    map<Property>? properties = message.properties;
    Property? testTag = properties is map<Property> ? properties["testTag"] : ();
    return testTag is string ? testTag : "";
}

// Counts an onError call that reports the handler's failure, under `<testTag>:onError`.
isolated function countHandlerFailureReported(string testTag, Error err) {
    if err.message() == INTENTIONAL_HANDLER_FAILURE {
        countFailedHandlerDelivery(testTag + ":onError");
    }
}

// Sends one tagged message to a service whose onMessage fails and waits for the redeliveries. Returns how many
// times onMessage ran, how many of those failures reached onError, and whether the message was dead-lettered.
function deliverToFailingService(Service svc, string queueName, string testTag, int expectedDeliveries,
        int expectedOnErrors) returns [int, int, boolean]|error {
    check drainQueue(queueName);
    check drainDeadLetters(testTag);
    lock {
        itAckFailedHandlerCounts[testTag] = 0;
        itAckFailedHandlerCounts[testTag + ":onError"] = 0;
    }
    Listener failingListener = check new (brokerUrl, username = username, password = password);
    check failingListener.attach(svc, testTag);
    check failingListener.'start();

    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    check prod->send("handler fails", {queueName}, properties = {"testTag": testTag});
    check prod->close();

    _ = waitUntil(isolated function () returns boolean => failedHandlerDeliveries(testTag) >= expectedDeliveries
        && failedHandlerDeliveries(testTag + ":onError") >= expectedOnErrors);
    // Before the stop: the last onError can run before the message is handed back, and stopping in between would
    // keep it from being dead-lettered.
    boolean deadLettered = check isDeadLettered(testTag, 10000);
    check failingListener.gracefulStop();
    return [failedHandlerDeliveries(testTag), failedHandlerDeliveries(testTag + ":onError"), deadLettered];
}

// A handler that returns an error hasn't processed the message, so in every mode it is redelivered and
// dead-lettered, like a message that fails data binding.
@test:Config {
    groups: ["integration", "ack"]
}
function testItAckAutoReturnedErrorIsDeadLettered() returns error? {
    Service svc = @ServiceConfig {
        queueName: "it.ack.auto.returnederror.queue",
        sessionAckMode: AUTO_ACKNOWLEDGE,
        redeliveryPolicy: {maximumRedeliveries: 2, initialRedeliveryDelay: 200, redeliveryDelay: 200}
    } service object {
        remote function onMessage(Message message) returns error? {
            countFailedHandlerDelivery(testTagOf(message));
            return error(INTENTIONAL_HANDLER_FAILURE);
        }

        remote function onError(Error err) returns error? {
            countHandlerFailureReported("it-ack-auto-returnederror", err);
        }
    };
    [int, int, boolean] [deliveries, onErrors, deadLettered] = check deliverToFailingService(svc,
        "it.ack.auto.returnederror.queue", "it-ack-auto-returnederror", 3, 3);
    test:assertEquals(deliveries, 3, "the failed message should be delivered 1 + maximumRedeliveries times");
    test:assertEquals(onErrors, 3, "each returned error should reach onError");
    test:assertTrue(deadLettered,
        "a message whose handler returned an error should be moved to ActiveMQ.DLQ, not acknowledged");
}

@test:Config {
    groups: ["integration", "ack"]
}
function testItAckAutoPanicIsDeadLettered() returns error? {
    Service svc = @ServiceConfig {
        queueName: "it.ack.auto.panic.queue",
        sessionAckMode: AUTO_ACKNOWLEDGE,
        redeliveryPolicy: {maximumRedeliveries: 2, initialRedeliveryDelay: 200, redeliveryDelay: 200}
    } service object {
        remote function onMessage(Message message) returns error? {
            countFailedHandlerDelivery(testTagOf(message));
            panic error("intentional handler panic");
        }
    };
    [int, int, boolean] [deliveries, _, deadLettered] = check deliverToFailingService(svc,
        "it.ack.auto.panic.queue", "it-ack-auto-panic", 3, 0);
    test:assertEquals(deliveries, 3, "the failed message should be delivered 1 + maximumRedeliveries times");
    test:assertTrue(deadLettered,
        "a message whose handler panicked should be moved to ActiveMQ.DLQ, not acknowledged");
}

@test:Config {
    groups: ["integration", "ack"]
}
function testItAckDupsOkReturnedErrorIsDeadLettered() returns error? {
    Service svc = @ServiceConfig {
        queueName: "it.ack.dups.returnederror.queue",
        sessionAckMode: DUPS_OK_ACKNOWLEDGE,
        redeliveryPolicy: {maximumRedeliveries: 2, initialRedeliveryDelay: 200, redeliveryDelay: 200}
    } service object {
        remote function onMessage(Message message) returns error? {
            countFailedHandlerDelivery(testTagOf(message));
            return error(INTENTIONAL_HANDLER_FAILURE);
        }

        remote function onError(Error err) returns error? {
            countHandlerFailureReported("it-ack-dups-returnederror", err);
        }
    };
    [int, int, boolean] [deliveries, onErrors, deadLettered] = check deliverToFailingService(svc,
        "it.ack.dups.returnederror.queue", "it-ack-dups-returnederror", 3, 3);
    test:assertEquals(deliveries, 3, "the failed message should be delivered 1 + maximumRedeliveries times");
    test:assertEquals(onErrors, 3, "each returned error should reach onError");
    test:assertTrue(deadLettered,
        "a message whose handler returned an error should be moved to ActiveMQ.DLQ, not acknowledged");
}

isolated int itAckDupsOkTopicGoodCount = 0;

// ActiveMQ can't redeliver a topic message it acknowledges lazily, so a DUPS_OK_ACKNOWLEDGE topic service
// acknowledges each message instead: a failed message is still redelivered and dead-lettered.
@test:Config {
    groups: ["integration", "ack"]
}
function testItAckDupsOkTopicReturnedErrorIsDeadLettered() returns error? {
    string topicName = "it.ack.dups.returnederror.topic";
    string testTag = "it-ack-dups-topic-returnederror";
    check drainDeadLetters(testTag);
    lock {
        itAckFailedHandlerCounts[testTag] = 0;
        itAckFailedHandlerCounts[testTag + ":onError"] = 0;
    }
    lock { itAckDupsOkTopicGoodCount = 0; }

    // Durable, because the broker dead-letters only what it keeps: a non-durable subscriber's messages are
    // discarded once their redeliveries run out.
    Listener topicListener = check new (brokerUrl, username = username, password = password,
        clientID = "it-ack-dups-topic-client");
    Service svc = @ServiceConfig {
        topicName: "it.ack.dups.returnederror.topic",
        consumerType: DURABLE,
        subscriberName: "it-ack-dups-topic-sub",
        sessionAckMode: DUPS_OK_ACKNOWLEDGE,
        redeliveryPolicy: {maximumRedeliveries: 2, initialRedeliveryDelay: 200, redeliveryDelay: 200}
    } service object {
        remote function onMessage(Message message) returns error? {
            string failingTag = testTagOf(message);
            if failingTag != "" {
                countFailedHandlerDelivery(failingTag);
                return error(INTENTIONAL_HANDLER_FAILURE);
            }
            lock { itAckDupsOkTopicGoodCount += 1; }
        }

        remote function onError(Error err) returns error? {
            countHandlerFailureReported("it-ack-dups-topic-returnederror", err);
        }
    };
    check topicListener.attach(svc, "it-ack-dups-topic-returnederror-svc");
    check topicListener.'start();

    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    check prod->send("handler fails", {topicName}, properties = {"testTag": testTag});
    check prod->send("handler succeeds", {topicName});
    check prod->close();

    _ = waitUntil(isolated function () returns boolean {
        int good;
        lock { good = itAckDupsOkTopicGoodCount; }
        return good >= 1 && failedHandlerDeliveries("it-ack-dups-topic-returnederror") >= 3
            && failedHandlerDeliveries("it-ack-dups-topic-returnederror:onError") >= 3;
    });
    // Before the stop, which could otherwise come before the message is handed back.
    boolean deadLettered = check isDeadLettered(testTag, 10000);
    check topicListener.gracefulStop();

    test:assertEquals(failedHandlerDeliveries(testTag), 3,
        "the failed message should be delivered 1 + maximumRedeliveries times");
    test:assertEquals(failedHandlerDeliveries(testTag + ":onError"), 3, "each returned error should reach onError");
    lock {
        test:assertEquals(itAckDupsOkTopicGoodCount, 1, "the other message should be delivered once");
    }
    test:assertTrue(deadLettered,
        "a topic message whose handler returned an error should be moved to ActiveMQ.DLQ, not dropped");
}

isolated int itAckClientReturnedErrorGoodCount = 0;

// Without handing the failed message back, acknowledging the next message would remove it too.
@test:Config {
    groups: ["integration", "ack"]
}
function testItAckClientAcknowledgeReturnedErrorIsDeadLettered() returns error? {
    string queueName = "it.ack.client.returnederror.queue";
    string testTag = "it-ack-client-returnederror";
    check drainQueue(queueName);
    check drainDeadLetters(testTag);
    lock {
        itAckFailedHandlerCounts[testTag] = 0;
        itAckFailedHandlerCounts[testTag + ":onError"] = 0;
    }
    lock { itAckClientReturnedErrorGoodCount = 0; }

    Listener clientAckListener = check new (brokerUrl, username = username, password = password);
    Service svc = @ServiceConfig {
        queueName: "it.ack.client.returnederror.queue",
        sessionAckMode: CLIENT_ACKNOWLEDGE,
        redeliveryPolicy: {maximumRedeliveries: 2, initialRedeliveryDelay: 200, redeliveryDelay: 200}
    } service object {
        remote function onMessage(Message message, Caller caller) returns error? {
            string failingTag = testTagOf(message);
            if failingTag != "" {
                countFailedHandlerDelivery(failingTag);
                return error(INTENTIONAL_HANDLER_FAILURE);
            }
            lock { itAckClientReturnedErrorGoodCount += 1; }
            check caller->acknowledge(message);
        }

        remote function onError(Error err) returns error? {
            countHandlerFailureReported("it-ack-client-returnederror", err);
        }
    };
    check clientAckListener.attach(svc, "it-ack-client-returnederror-svc");
    check clientAckListener.'start();

    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    check prod->send("handler fails", {queueName}, properties = {"testTag": testTag});
    check prod->send("handler succeeds", {queueName});
    check prod->close();

    _ = waitUntil(isolated function () returns boolean {
        int good;
        lock { good = itAckClientReturnedErrorGoodCount; }
        return good >= 1 && failedHandlerDeliveries("it-ack-client-returnederror") >= 3
            && failedHandlerDeliveries("it-ack-client-returnederror:onError") >= 3;
    });
    // Before the stop, which could otherwise come before the message is handed back.
    boolean deadLettered = check isDeadLettered(testTag, 10000);
    check clientAckListener.gracefulStop();

    test:assertEquals(failedHandlerDeliveries(testTag), 3,
        "the failed message should be delivered 1 + maximumRedeliveries times");
    test:assertEquals(failedHandlerDeliveries(testTag + ":onError"), 3, "each returned error should reach onError");
    lock {
        test:assertEquals(itAckClientReturnedErrorGoodCount, 1, "the other message should be processed once");
    }
    test:assertTrue(deadLettered,
        "a message whose handler returned an error should be moved to ActiveMQ.DLQ, not removed by a later acknowledge");
}

type ItAckTextMessage record {|
    *Message;
    string payload;
|};

function newRecoverConsumer(string queueName) returns MessageConsumer|Error {
    return new (brokerUrl, username = username, password = password, ackMode = CLIENT_ACKNOWLEDGE,
        destination = {queueName},
        redeliveryPolicy = {maximumRedeliveries: 2, initialRedeliveryDelay: 200, redeliveryDelay: 200}
    );
}

@test:Config {
    groups: ["integration", "ack"]
}
function testItAckConsumerRecoverRetriesThenDeadLetters() returns error? {
    string queueName = "it.ack.consumer.recover.queue";
    string testTag = "it-ack-consumer-recover";
    check drainQueue(queueName);
    check drainDeadLetters(testTag);
    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    check prod->send("always fails", {queueName}, properties = {"testTag": testTag});
    check prod->send("succeeds", {queueName});
    check prod->close();

    MessageConsumer consumer = check newRecoverConsumer(queueName);
    [string, boolean?][] received = [];
    foreach int i in 0 ..< 4 {
        ItAckTextMessage? message = check consumer->receive(5000);
        if message is () {
            break;
        }
        received.push([message.payload, message.redelivered]);
        if message.payload == "always fails" {
            check consumer->recover();
        } else {
            check consumer->acknowledge(message);
        }
    }
    boolean deadLettered = check isDeadLettered(testTag, 10000);
    check consumer->close();

    test:assertEquals(received,
        [["always fails", false], ["always fails", true], ["always fails", true], ["succeeds", false]],
        "the failed message should be received 1 + maximumRedeliveries times, before the next one");
    test:assertTrue(deadLettered, "the failed message should be moved to ActiveMQ.DLQ once its redeliveries run out");
    test:assertFalse(check hasMessage(queueName), "no message should be left in the queue");
}

type ItAckIntMessage record {|
    *Message;
    int payload;
|};

// receive leaves a message it can't bind unsettled. Handing it back retries it under the redelivery policy, and it is
// dead-lettered once its redeliveries run out.
@test:Config {
    groups: ["integration", "ack"],
    dataProvider: itAckExplicitModes
}
function testItAckConsumerBindingFailureRetriesThenDeadLetters(AcknowledgementMode ackMode) returns error? {
    string queueName = "it.ack.consumer.binding." + ackMode;
    string testTag = "it-ack-consumer-binding-" + ackMode;
    check drainQueue(queueName);
    check drainDeadLetters(testTag);
    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    check prod->send("not an int", {queueName}, properties = {"testTag": testTag});
    check prod->send(1, {queueName});
    check prod->close();

    MessageConsumer consumer = check new (brokerUrl, username = username, password = password, ackMode = ackMode,
        destination = {queueName},
        redeliveryPolicy = {maximumRedeliveries: 2, initialRedeliveryDelay: 200, redeliveryDelay: 200});
    string[] received = [];
    foreach int i in 0 ..< 4 {
        ItAckIntMessage|Error? message = consumer->receive(5000);
        if message is Error {
            received.push("error");
            check handBack(consumer, ackMode);
        } else if message is ItAckIntMessage {
            received.push(message.payload.toString());
            if ackMode == CLIENT_ACKNOWLEDGE {
                check consumer->acknowledge(message);
            } else {
                check consumer->'commit();
            }
        }
    }
    boolean deadLettered = check isDeadLettered(testTag, 10000);
    check consumer->close();

    test:assertEquals(received, ["error", "error", "error", "1"],
        "the message that can't be bound should be received 1 + maximumRedeliveries times, before the next one");
    test:assertTrue(deadLettered, "the message that can't be bound should be moved to ActiveMQ.DLQ");
    test:assertFalse(check hasMessage(queueName), "no message should be left in the queue");
}

function itAckExplicitModes() returns AcknowledgementMode[][] => [[CLIENT_ACKNOWLEDGE], [SESSION_TRANSACTED]];

function handBack(MessageConsumer consumer, AcknowledgementMode ackMode) returns Error? {
    if ackMode == CLIENT_ACKNOWLEDGE {
        return consumer->recover();
    }
    return consumer->'rollback();
}

@test:Config {
    groups: ["integration", "ack"]
}
function testItAckConsumerRecoverCoversOnlyUnacknowledgedMessages() returns error? {
    string queueName = "it.ack.consumer.recover.scope.queue";
    check drainQueue(queueName);
    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    foreach string payload in ["1", "2", "3"] {
        check prod->send(payload, {queueName});
    }
    check prod->close();

    MessageConsumer consumer = check newRecoverConsumer(queueName);
    ItAckTextMessage? first = check consumer->receive(5000);
    if first is () {
        test:assertFail("the first message should be received");
    }
    check consumer->acknowledge(first);
    // Nothing is unacknowledged, so this has nothing to hand back.
    check consumer->recover();
    ItAckTextMessage? second = check consumer->receive(5000);
    ItAckTextMessage? third = check consumer->receive(5000);
    check consumer->recover();
    ItAckTextMessage? secondAgain = check consumer->receive(5000);
    ItAckTextMessage? thirdAgain = check consumer->receive(5000);
    if thirdAgain is ItAckTextMessage {
        check consumer->acknowledge(thirdAgain);
    }
    check consumer->close();

    test:assertEquals([first.payload, second?.payload, third?.payload], ["1", "2", "3"]);
    test:assertEquals([secondAgain?.payload, thirdAgain?.payload], ["2", "3"],
        "both unacknowledged messages should be redelivered in order, and the acknowledged one shouldn't");
    test:assertEquals([secondAgain?.redelivered, thirdAgain?.redelivered], [true, true]);
    test:assertFalse(check hasMessage(queueName), "no message should be left in the queue");
}

@test:Config {
    groups: ["integration", "ack"]
}
function testItAckConsumerRecoverRequiresClientAcknowledge() returns error? {
    AcknowledgementMode[] otherModes = [AUTO_ACKNOWLEDGE, DUPS_OK_ACKNOWLEDGE, SESSION_TRANSACTED];
    foreach AcknowledgementMode ackMode in otherModes {
        MessageConsumer consumer = check new (brokerUrl, username = username, password = password,
            ackMode = ackMode, destination = {queueName: "it.ack.consumer.recover.mode.queue"});
        Error? recovered = consumer->recover();
        check consumer->close();
        test:assertTrue(recovered is Error, string `recover should fail in ${ackMode} mode`);
        if recovered is Error {
            test:assertEquals(recovered.message(), "Failed to recover session: 'recover' is only valid when the "
                    + "consumer is configured with ackMode: CLIENT_ACKNOWLEDGE");
        }
    }

    MessageConsumer closedConsumer = check newRecoverConsumer("it.ack.consumer.recover.mode.queue");
    check closedConsumer->close();
    Error? recovered = closedConsumer->recover();
    test:assertTrue(recovered is Error, "recover should fail on a closed consumer");
    if recovered is Error {
        test:assertEquals(recovered.message(), "ActiveMQ consumer is already closed");
    }
}

isolated function hasMessage(string queueName) returns boolean|error {
    MessageConsumer consumer = check new (brokerUrl, username = username, password = password,
        destination = {queueName});
    Message? message = check consumer->receive(1000);
    check consumer->close();
    return message is Message;
}

// Takes the poison test's dead-lettered message, waiting up to timeoutMs. The connector can't read the
// ObjectMessage, so receive returns an error for it, but the message is still consumed. Only that error
// counts as the message arriving; any other receive error is returned so it isn't mistaken for one.
isolated function takePoisonDeadLetter(int timeoutMs) returns boolean|error {
    MessageConsumer dlqConsumer = check new (brokerUrl, username = username, password = password,
        destination = {queueName: "ActiveMQ.DLQ"}, messageSelector = POISON_DLQ_SELECTOR);
    Message|Error? deadLettered = dlqConsumer->receive(timeoutMs);
    check dlqConsumer->close();
    if deadLettered is Error {
        if deadLettered.message().includes("Forbidden class java.util.ArrayList") {
            return true;
        }
        return deadLettered;
    }
    return false;
}

isolated function drainDeadLetters(string testTag) returns error? {
    MessageConsumer drainer = check new (brokerUrl, username = username, password = password,
        destination = {queueName: "ActiveMQ.DLQ"}, messageSelector = string `testTag = '${testTag}'`);
    error? drainError = ();
    do {
        Message? msg = check drainer->receive(1000);
        while msg is Message {
            msg = check drainer->receive(500);
        }
    } on fail error e {
        drainError = e;
    }
    check drainer->close();
    if drainError is error {
        return drainError;
    }
}

isolated function isDeadLettered(string testTag, int timeoutMs = 2000) returns boolean|error {
    MessageConsumer dlqConsumer = check new (brokerUrl, username = username, password = password,
        destination = {queueName: "ActiveMQ.DLQ"}, messageSelector = string `testTag = '${testTag}'`);
    Message|Error? deadLettered = dlqConsumer->receive(timeoutMs);
    check dlqConsumer->close();
    return deadLettered is Message;
}
