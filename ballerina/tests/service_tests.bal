// Copyright (c) 2025, WSO2 LLC. (http://www.wso2.org).
//
// WSO2 LLC. licenses this file to you under the Apache License,
// Version 2.0 (the "License"); you may not use this file except
// in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

import ballerina/lang.runtime;
import ballerina/test;

listener Listener activemqListener = check new Listener(BROKER_URL);

isolated int queueServiceReceivedMessageCount = 0;
isolated int topicServiceReceivedMessageCount = 0;
isolated string? queueServiceReceivedMessage = ();

@test:Config {
    groups: ["service"]
}
isolated function testQueueService() returns error? {
    Service consumerSvc = @ServiceConfig {
        queueName: "service-test-queue"
    } service object {
        remote function onMessage(Message message) returns error? {
            string msg = check string:fromBytes(check message.payload.ensureType());
            lock {
                queueServiceReceivedMessageCount += 1;
            }
            lock {
                queueServiceReceivedMessage = msg;
            }
        }
    };
    check activemqListener.attach(consumerSvc, "test-queue-service");

    check sendToQueue(BROKER_URL, "service-test-queue", "Hello World from queue");

    runtime:sleep(2);

    int count = 0;
    lock {
        count = queueServiceReceivedMessageCount;
    }
    test:assertEquals(count, 1, "'service-test-queue' did not receive the expected number of messages");

    string? msg = ();
    lock {
        msg = queueServiceReceivedMessage;
    }
    test:assertEquals(msg, "Hello World from queue", "Received message content does not match");
}

@test:Config {
    groups: ["service"]
}
isolated function testTopicService() returns error? {
    Service consumerSvc = @ServiceConfig {
        topicName: "service-test-topic",
        subscriberName: "sub-1"
    } service object {
        remote function onMessage(Message message) returns error? {
            lock {
                topicServiceReceivedMessageCount += 1;
            }
        }
    };
    check activemqListener.attach(consumerSvc, "test-topic-service");

    runtime:sleep(2);

    check sendToTopic(BROKER_URL, "service-test-topic", "Hello World from topic");

    runtime:sleep(2);
    lock {
        test:assertEquals(topicServiceReceivedMessageCount, 1,
            "'service-test-topic' did not receive the expected number of messages");
    }
}

isolated int serviceWithCallerReceivedMsgCount = 0;

@test:Config {
    groups: ["service"]
}
isolated function testServiceWithCaller() returns error? {
    Service consumerSvc = @ServiceConfig {
        sessionAckMode: CLIENT_ACKNOWLEDGE,
        queueName: "service-caller-test-queue"
    } service object {
        remote function onMessage(Message message, Caller caller) returns error? {
            lock {
                serviceWithCallerReceivedMsgCount += 1;
            }
            check caller->acknowledge(message);
        }
    };
    check activemqListener.attach(consumerSvc, "test-caller-svc");

    check sendToQueue(BROKER_URL, "service-caller-test-queue", "Hello World with caller");

    runtime:sleep(2);
    lock {
        test:assertEquals(serviceWithCallerReceivedMsgCount, 1,
            "'service-caller-test-queue' did not receive the expected number of messages");
    }
}

isolated int serviceWithTransactionsMsgCount = 0;

@test:Config {
    groups: ["service", "transaction"]
}
isolated function testServiceWithTransactions() returns error? {
    Service consumerSvc = @ServiceConfig {
        sessionAckMode: SESSION_TRANSACTED,
        queueName: "trx-service-test-queue"
    } service object {
        isolated remote function onMessage(Message message, Caller caller) returns error? {
            lock {
                serviceWithTransactionsMsgCount += 1;
            }
            check caller->'commit();
        }
    };
    check activemqListener.attach(consumerSvc, "test-transacted-svc");

    check sendToQueue(BROKER_URL, "trx-service-test-queue", "Transaction test message");

    runtime:sleep(2);
    lock {
        test:assertEquals(serviceWithTransactionsMsgCount, 1,
            "'trx-service-test-queue' did not receive the expected number of messages");
    }
}

isolated int ServiceWithTransactionsRollbackMsgCount = 0;

@test:Config {
    groups: ["service", "transaction"]
}
isolated function testServiceWithTransactionsRollback() returns error? {
    Service consumerSvc = @ServiceConfig {
        sessionAckMode: SESSION_TRANSACTED,
        queueName: "trx-rollback-service-test-queue"
    } service object {
        isolated remote function onMessage(Message message, Caller caller) returns error? {
            int count = 0;
            lock {
                ServiceWithTransactionsRollbackMsgCount += 1;
                count = ServiceWithTransactionsRollbackMsgCount;
            }
            if count == 1 {
                check caller->'rollback();
            } else {
                check caller->'commit();
            }
        }
    };
    check activemqListener.attach(consumerSvc, "test-rollback-svc");

    check sendToQueue(BROKER_URL, "trx-rollback-service-test-queue", "Rollback test message");

    runtime:sleep(4);
    lock {
        test:assertEquals(ServiceWithTransactionsRollbackMsgCount, 2,
            "'trx-rollback-service-test-queue' did not receive the expected number of messages");
    }
}

isolated int durableTopicServiceReceivedMsgCount = 0;

@test:Config {
    groups: ["service", "topics"]
}
isolated function testDurableTopicService() returns error? {
    Service consumerSvc = @ServiceConfig {
        topicName: "service-durable-topic",
        consumerType: DURABLE,
        subscriberName: "durable-sub-1"
    } service object {
        remote function onMessage(Message message) returns error? {
            lock {
                durableTopicServiceReceivedMsgCount += 1;
            }
        }
    };
    check activemqListener.attach(consumerSvc, "test-durable-topic-service");

    runtime:sleep(5);

    check sendToTopic(BROKER_URL, "service-durable-topic", "Hello durable subscriber");

    runtime:sleep(5);
    lock {
        test:assertEquals(durableTopicServiceReceivedMsgCount, 1,
            "'service-durable-topic' did not receive the expected number of messages");
    }
}

isolated int exclusiveQueueServiceReceivedMsgCount = 0;

@test:Config {
    groups: ["service"]
}
isolated function testExclusiveQueueService() returns error? {
    Service consumerSvc = @ServiceConfig {
        queueName: "service-exclusive-queue",
        exclusive: true
    } service object {
        remote function onMessage(Message message) returns error? {
            lock {
                exclusiveQueueServiceReceivedMsgCount += 1;
            }
        }
    };
    check activemqListener.attach(consumerSvc, "test-exclusive-service");

    check sendToQueue(BROKER_URL, "service-exclusive-queue", "Exclusive consumer message");

    runtime:sleep(2);
    lock {
        test:assertEquals(exclusiveQueueServiceReceivedMsgCount, 1,
            "'service-exclusive-queue' did not receive the expected number of messages");
    }
}

isolated int messageSelectorServiceReceivedMsgCount = 0;

@test:Config {
    groups: ["service"]
}
isolated function testMessageSelectorService() returns error? {
    Service consumerSvc = @ServiceConfig {
        queueName: "service-selector-queue",
        messageSelector: "priority = 'high'"
    } service object {
        remote function onMessage(Message message) returns error? {
            lock {
                messageSelectorServiceReceivedMsgCount += 1;
            }
        }
    };
    check activemqListener.attach(consumerSvc, "test-selector-service");

    check sendToQueueWithProperties(BROKER_URL, "service-selector-queue", "Low priority message",
        {priority: "low"});
    check sendToQueueWithProperties(BROKER_URL, "service-selector-queue", "High priority message",
        {priority: "high"});
    check sendToQueueWithProperties(BROKER_URL, "service-selector-queue", "Medium priority message",
        {priority: "medium"});

    runtime:sleep(2);
    lock {
        test:assertEquals(messageSelectorServiceReceivedMsgCount, 1,
            "'service-selector-queue' should receive only messages matching selector");
    }
}

isolated int exclusiveTopicServiceReceivedMsgCount = 0;

@test:Config {
    groups: ["service"]
}
isolated function testExclusiveTopicService() returns error? {
    Service consumerSvc = @ServiceConfig {
        topicName: "service-exclusive-topic",
        exclusive: true
    } service object {
        remote function onMessage(Message message) returns error? {
            _ = message;
            lock {
                exclusiveTopicServiceReceivedMsgCount += 1;
            }
        }
    };
    check activemqListener.attach(consumerSvc, "test-exclusive-topic-service");

    check sendToTopic(BROKER_URL, "service-exclusive-topic", "Exclusive topic message");

    boolean received = waitUntil(isolated function() returns boolean {
        lock {
            return exclusiveTopicServiceReceivedMsgCount == 1;
        }
    });
    test:assertTrue(received, "'service-exclusive-topic' did not receive the expected message");
}

isolated string? nonTransactedCallerCommitError = ();

@test:Config {
    groups: ["service"]
}
isolated function testCallerCommitInNonTransactedService() returns error? {
    Service consumerSvc = @ServiceConfig {
        queueName: "service-notx-commit-queue"
    } service object {
        remote function onMessage(Message message, Caller caller) returns error? {
            _ = message;
            Error? committed = caller->'commit();
            lock {
                nonTransactedCallerCommitError = committed is Error ? committed.message() : "no error";
            }
        }
    };
    check activemqListener.attach(consumerSvc, "test-notx-commit-service");

    check sendToQueue(BROKER_URL, "service-notx-commit-queue", "commit outside a transacted session");

    boolean done = waitUntil(isolated function() returns boolean {
        lock {
            return nonTransactedCallerCommitError !is ();
        }
    });
    test:assertTrue(done, "onMessage did not run");
    lock {
        string? commitError = nonTransactedCallerCommitError;
        test:assertTrue(commitError is string && commitError.includes("Not a transacted session"),
            string `commit in a non-transacted service should fail, got: ${commitError ?: "nothing"}`);
    }
}
