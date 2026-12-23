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
import ballerina/time;

isolated int itCleanupListenerCount = 0;

@test:Config {
    groups: ["integration", "cleanup"]
}
function testItProducerCloseIdempotent() returns error? {
    MessageProducer producer = check new (brokerUrl, username = username, password = password);
    check producer->close();
    do { check producer->close(); } on fail { }
}

@test:Config {
    groups: ["integration", "cleanup"]
}
function testItListenerCloseIdempotent() returns error? {
    Listener lst = check new (brokerUrl, username = username, password = password);
    check lst.gracefulStop();
    do { check lst.gracefulStop(); } on fail { }
}

@test:Config {
    groups: ["integration", "cleanup"]
}
function testItNoMessageLossHappyPath() returns error? {
    check drainQueue("it.cleanup.nomsg.queue");
    lock {
        itCleanupListenerCount = 0;
    }

    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    int messageCount = 10;
    foreach int i in 1 ... messageCount {
        check prod->send(string `message-${i}`.toBytes(), {queueName: "it.cleanup.nomsg.queue"});
    }
    check prod->close();

    MessageConsumer cons = check new (brokerUrl,
        username = username, password = password, destination = {queueName: "it.cleanup.nomsg.queue"});
    int received = 0;
    Message? msg = check cons->receive(5000);
    while msg is Message {
        received += 1;
        msg = check cons->receive(2000);
    }
    check cons->close();

    test:assertEquals(received, messageCount,
        string `should receive all ${messageCount} messages — none lost, none duplicated`);
}

@test:Config {
    groups: ["integration", "cleanup"]
}
function testItListenerServiceCleanup() returns error? {
    check drainQueue("it.cleanup.listener.queue");
    lock {
        itCleanupListenerCount = 0;
    }
    Listener cleanupListener = check new (brokerUrl, username = username, password = password);
    Service cleanupSvc = @ServiceConfig {
        queueName: "it.cleanup.listener.queue"
    } service object {
        remote function onMessage(Message message) returns error? {
            lock {
                itCleanupListenerCount += 1;
            }
        }
    };
    check cleanupListener.attach(cleanupSvc, "it-cleanup-svc");
    check cleanupListener.'start();

    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    check prod->send("cleanup test".toBytes(), {queueName: "it.cleanup.listener.queue"});
    check prod->close();

    runtime:sleep(4);

    lock {
        test:assertEquals(itCleanupListenerCount, 1, "service should receive the message");
    }
    check cleanupListener.gracefulStop();
}

@test:Config {
    groups: ["integration", "cleanup"]
}
function testItListenerStartAfterDetach() returns error? {
    check drainQueue("it.cleanup.detach.queue");
    Listener detachListener = check new (brokerUrl, username = username, password = password);
    Service detachSvc = @ServiceConfig {
        queueName: "it.cleanup.detach.queue"
    } service object {
        remote function onMessage(Message message) returns error? {
        }
    };
    check detachListener.attach(detachSvc, "it-detach-svc");
    check detachListener.'start();
    check detachListener.detach(detachSvc);

    check detachListener.'start();
    check detachListener.gracefulStop();
}

@test:Config {
    groups: ["integration", "cleanup"]
}
function testItDetachFromAnotherListenerReturnsError() returns error? {
    check drainQueue("it.cleanup.foreign.detach.queue");
    Listener ownerListener = check new (brokerUrl, username = username, password = password);
    Listener otherListener = check new (brokerUrl, username = username, password = password);
    Service ownedSvc = @ServiceConfig {
        queueName: "it.cleanup.foreign.detach.queue"
    } service object {
        remote function onMessage(Message message) returns error? {
        }
    };
    check ownerListener.attach(ownedSvc, "it-foreign-detach-svc");
    check ownerListener.'start();

    error? result = otherListener.detach(ownedSvc);

    // The owner still has its service, so it stops cleanly.
    check ownerListener.gracefulStop();
    check otherListener.gracefulStop();
    if result !is error {
        test:assertFail("detaching a service from a listener it isn't attached to should return an error");
    }
    test:assertTrue(result.message().includes("isn't attached to this listener"), result.message());
}

isolated int itSharedServiceCount = 0;

@test:Config {
    groups: ["integration", "cleanup"]
}
function testItDetachFromOneListenerKeepsTheOther() returns error? {
    check drainQueue("it.cleanup.shared.service.queue");
    lock { itSharedServiceCount = 0; }
    Listener firstListener = check new (brokerUrl, username = username, password = password);
    Listener secondListener = check new (brokerUrl, username = username, password = password);
    Service sharedSvc = @ServiceConfig {
        queueName: "it.cleanup.shared.service.queue"
    } service object {
        remote function onMessage(Message message) returns error? {
            if message.payload == "after detach".toBytes() {
                lock { itSharedServiceCount += 1; }
            }
        }
    };
    check firstListener.attach(sharedSvc, "it-shared-svc");
    check secondListener.attach(sharedSvc, "it-shared-svc");
    check firstListener.'start();
    check secondListener.'start();

    check firstListener.detach(sharedSvc);
    check firstListener.gracefulStop();

    // Only the second listener is left to receive it.
    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    check prod->send("after detach".toBytes(), {queueName: "it.cleanup.shared.service.queue"});
    check prod->close();
    int received = 0;
    foreach int i in 0 ..< 50 {
        lock { received = itSharedServiceCount; }
        if received > 0 {
            break;
        }
        runtime:sleep(0.1);
    }
    error? secondDetach = secondListener.detach(sharedSvc);
    check secondListener.gracefulStop();
    test:assertEquals(received, 1, "the second listener should still deliver to the service");
    test:assertEquals(secondDetach, (), "the service should still be attached to the second listener");
}

@test:Config {
    groups: ["integration", "cleanup"]
}
function testItListenerGracefulStopAfterPartialDetach() returns error? {
    check drainQueue("it.cleanup.detach2.queue");
    check drainQueue("it.cleanup.detach3.queue");
    Listener partialDetachListener = check new (brokerUrl, username = username, password = password);
    Service svcA = @ServiceConfig {
        queueName: "it.cleanup.detach2.queue"
    } service object {
        remote function onMessage(Message message) returns error? {
        }
    };
    Service svcB = @ServiceConfig {
        queueName: "it.cleanup.detach3.queue"
    } service object {
        remote function onMessage(Message message) returns error? {
        }
    };
    check partialDetachListener.attach(svcA, "it-detach-svc-a");
    check partialDetachListener.attach(svcB, "it-detach-svc-b");
    check partialDetachListener.'start();
    check partialDetachListener.detach(svcA);
    check partialDetachListener.gracefulStop();
}

isolated int itDetachStopsDeliveryCount = 0;

@test:Config {
    groups: ["integration", "cleanup"]
}
function testItListenerDetachStopsDelivery() returns error? {
    check drainQueue("it.cleanup.detach.stops.delivery.queue");
    lock { itDetachStopsDeliveryCount = 0; }
    Listener detachDeliveryListener = check new (brokerUrl, username = username, password = password);
    Service detachDeliverySvc = @ServiceConfig {
        queueName: "it.cleanup.detach.stops.delivery.queue"
    } service object {
        remote function onMessage(Message message) returns error? {
            lock { itDetachStopsDeliveryCount += 1; }
        }
    };
    check detachDeliveryListener.attach(detachDeliverySvc, "it-detach-stops-delivery-svc");
    check detachDeliveryListener.'start();

    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    check prod->send("before detach".toBytes(), {queueName: "it.cleanup.detach.stops.delivery.queue"});

    runtime:sleep(3);
    int countBeforeDetach = 0;
    lock { countBeforeDetach = itDetachStopsDeliveryCount; }
    test:assertEquals(countBeforeDetach, 1, "service should receive the message before detaching");

    check detachDeliveryListener.detach(detachDeliverySvc);

    check prod->send("after detach".toBytes(), {queueName: "it.cleanup.detach.stops.delivery.queue"});
    check prod->close();

    runtime:sleep(3);
    int countAfterDetach = 0;
    lock { countAfterDetach = itDetachStopsDeliveryCount; }
    test:assertEquals(countAfterDetach, 1,
        "detach() should stop delivery -- the second message must not reach the detached service");

    check detachDeliveryListener.gracefulStop();
}

// How long a stop called from onMessage took, and its result; "" until it returns.
isolated [decimal, string] selfStop = [-1, ""];

isolated function recordSelfStop(decimal startedAt, error? result) {
    decimal seconds = time:monotonicNow() - startedAt;
    string outcome = result is error ? result.message() : "ok";
    lock {
        selfStop = [seconds, outcome];
    }
}

isolated function selfStopOutcome() returns [decimal, string] {
    lock {
        return [selfStop[0], selfStop[1]];
    }
}

isolated function resetSelfStop() {
    lock {
        selfStop = [-1, ""];
    }
}

@test:Config {
    groups: ["integration", "cleanup"]
}
function testItDetachFromItsOwnOnMessageReturnsPromptly() returns error? {
    string queueName = "it.cleanup.selfdetach.queue";
    check drainQueue(queueName);
    resetSelfStop();
    final Listener selfDetachListener = check new (brokerUrl, username = username, password = password);
    Service svc = @ServiceConfig {
        queueName: "it.cleanup.selfdetach.queue"
    } service object {
        remote function onMessage(Message message) returns error? {
            decimal startedAt = time:monotonicNow();
            recordSelfStop(startedAt, selfDetachListener.detach(self));
        }
    };
    check selfDetachListener.attach(svc, "it-self-detach-svc");
    check selfDetachListener.'start();
    check sendToQueue(BROKER_URL, queueName, "detach yourself");

    _ = waitUntil(isolated function () returns boolean => selfStopOutcome()[1] != "");
    check selfDetachListener.gracefulStop();
    [decimal, string] [seconds, result] = selfStopOutcome();
    test:assertEquals(result, "ok", "detach from onMessage should succeed");
    test:assertTrue(seconds < 5d, string `detach from onMessage took ${seconds} s`);
}

@test:Config {
    groups: ["integration", "cleanup"],
    dependsOn: [testItDetachFromItsOwnOnMessageReturnsPromptly]
}
function testItGracefulStopFromOnMessageReturnsPromptly() returns error? {
    string queueName = "it.cleanup.selfstop.queue";
    check drainQueue(queueName);
    resetSelfStop();
    final Listener selfStopListener = check new (brokerUrl, username = username, password = password);
    Service svc = @ServiceConfig {
        queueName: "it.cleanup.selfstop.queue"
    } service object {
        remote function onMessage(Message message) returns error? {
            decimal startedAt = time:monotonicNow();
            recordSelfStop(startedAt, selfStopListener.gracefulStop());
        }
    };
    check selfStopListener.attach(svc, "it-self-stop-svc");
    check selfStopListener.'start();
    check sendToQueue(BROKER_URL, queueName, "stop the listener");

    _ = waitUntil(isolated function () returns boolean => selfStopOutcome()[1] != "", 45);
    [decimal, string] [seconds, result] = selfStopOutcome();
    test:assertEquals(result, "ok", "gracefulStop from onMessage should succeed");
    test:assertTrue(seconds < 5d, string `gracefulStop from onMessage took ${seconds} s`);
}

// The acknowledge's result after a stop from onMessage; "" until it returns.
isolated string selfStopAckResult = "";

isolated function recordSelfStopAck(error? result) {
    lock {
        selfStopAckResult = result is error ? result.message() : "ok";
    }
}

isolated function selfStopAckOutcome() returns string {
    lock {
        return selfStopAckResult;
    }
}

@test:Config {
    groups: ["integration", "cleanup"],
    dependsOn: [testItGracefulStopFromOnMessageReturnsPromptly]
}
function testItAcknowledgeAfterDetachAndStopFromOnMessageSucceeds() returns error? {
    string queueName = "it.cleanup.selfstop.ack.queue";
    check drainQueue(queueName);
    lock {
        selfStopAckResult = "";
    }
    final Listener selfStopAckListener = check new (brokerUrl, username = username, password = password);
    Service svc = @ServiceConfig {
        queueName: "it.cleanup.selfstop.ack.queue",
        sessionAckMode: CLIENT_ACKNOWLEDGE
    } service object {
        remote function onMessage(Message message, Caller caller) returns error? {
            // The detach takes the service out of the listener's list before the stop.
            error? detached = selfStopAckListener.detach(self);
            error? stopped = selfStopAckListener.gracefulStop();
            if detached is error || stopped is error {
                recordSelfStopAck(detached is error ? detached : stopped);
                return;
            }
            error? acknowledged = caller->acknowledge(message);
            recordSelfStopAck(acknowledged);
        }
    };
    check selfStopAckListener.attach(svc, "it-self-stop-ack-svc");
    check selfStopAckListener.'start();
    check sendToQueue(BROKER_URL, queueName, "acknowledge after the stop");

    _ = waitUntil(isolated function () returns boolean => selfStopAckOutcome() != "", 45);
    test:assertEquals(selfStopAckOutcome(), "ok", "the acknowledge after detach and gracefulStop should succeed");
    // Wait for the background close, then check the acknowledged message isn't redelivered.
    runtime:sleep(2);
    test:assertEquals(check receiveTexts(queueName), [], "the acknowledged message shouldn't come back");
}

isolated int itAttachedInHandlerCount = 0;

// With setAlwaysSessionAsync off, ActiveMQ would run onMessage on the thread that reads the broker's replies, and the
// attach would wait for its reply forever.
@test:Config {
    groups: ["integration", "cleanup"]
}
function testItAttachInOnMessageWithoutSessionAsync() returns error? {
    check drainQueue("it.cleanup.attach.outer.queue");
    check drainQueue("it.cleanup.attach.inner.queue");
    lock { itAttachedInHandlerCount = 0; }
    Listener attachListener = check new (brokerUrl, username = username, password = password,
        setAlwaysSessionAsync = false);
    Service innerSvc = @ServiceConfig {
        queueName: "it.cleanup.attach.inner.queue"
    } service object {
        remote function onMessage(Message message) returns error? {
            if message.payload == "inner".toBytes() {
                lock { itAttachedInHandlerCount += 1; }
            }
        }
    };
    Service outerSvc = @ServiceConfig {
        queueName: "it.cleanup.attach.outer.queue"
    } service object {
        remote function onMessage(Message message) returns error? {
            if message.payload == "outer".toBytes() {
                check attachListener.attach(innerSvc, "it-attach-inner-svc");
            }
        }
    };
    check attachListener.attach(outerSvc, "it-attach-outer-svc");
    check attachListener.'start();

    // Sent once the listener runs: a message waiting before that is delivered on the thread that starts it.
    MessageProducer prod = check new (brokerUrl, username = username, password = password);
    check prod->send("outer".toBytes(), {queueName: "it.cleanup.attach.outer.queue"});
    check prod->send("inner".toBytes(), {queueName: "it.cleanup.attach.inner.queue"});
    check prod->close();
    int received = 0;
    foreach int i in 0 ..< 100 {
        lock { received = itAttachedInHandlerCount; }
        if received > 0 {
            break;
        }
        runtime:sleep(0.1);
    }
    test:assertEquals(received, 1, "the service attached in onMessage should receive its message");
    check attachListener.gracefulStop();
}
