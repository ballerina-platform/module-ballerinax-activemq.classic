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

isolated int sslQueueReceivedMessageCount = 0;
isolated int sslTopicReceivedMessageCount = 0;
isolated int sslWithCertKeyReceivedMessageCount = 0;
isolated int sslJksKeyStoreMsgCount = 0;
isolated int sslTrustStoreRecordMsgCount = 0;

@test:Config {
    groups: ["ssl", "secure"]
}
isolated function testSSLQueueWithKeyStore() returns error? {
    lock {
        sslQueueReceivedMessageCount = 0;
    }

    Listener sslListener = check new (BROKER_SSL_URL, {
        secureSocket: {
            cert: SERVER_CERT_PATH,
            key: {
                path: CLIENT_KEYSTORE_PATH,
                password: KEYSTORE_PASSWORD,
                format: PKCS12
            }
        }
    });

    Service consumerSvc = @ServiceConfig {
        queueName: "ssl-test-queue"
    } service object {
        remote function onMessage(Message message) returns error? {
            lock {
                sslQueueReceivedMessageCount += 1;
            }
        }
    };

    check sslListener.attach(consumerSvc, "ssl-queue-service");
    check sslListener.start();

    runtime:sleep(1);

    check sendToQueue(BROKER_SSL_URL, "ssl-test-queue", "Hello from SSL queue");

    runtime:sleep(2);

    int count = 0;
    lock {
        count = sslQueueReceivedMessageCount;
    }
    check sslListener.gracefulStop();
    test:assertEquals(count, 1, "SSL queue did not receive the expected number of messages");
}

@test:Config {
    groups: ["ssl", "secure", "topics"]
}
isolated function testSSLTopicWithKeyStore() returns error? {
    Listener sslListener = check new (BROKER_SSL_URL, {
        secureSocket: {
            cert: SERVER_CERT_PATH,
            key: {
                path: CLIENT_KEYSTORE_PATH,
                password: KEYSTORE_PASSWORD,
                format: PKCS12
            }
        }
    });

    Service consumerSvc = @ServiceConfig {
        topicName: "ssl-test-topic",
        subscriberName: "ssl-sub-1"
    } service object {
        remote function onMessage(Message message) returns error? {
            lock {
                sslTopicReceivedMessageCount += 1;
            }
        }
    };

    check sslListener.attach(consumerSvc, "ssl-topic-service");
    check sslListener.start();

    runtime:sleep(2);

    check sendToTopic(BROKER_SSL_URL, "ssl-test-topic", "Hello from SSL topic");

    runtime:sleep(2);

    int count = 0;
    lock {
        count = sslTopicReceivedMessageCount;
    }
    check sslListener.gracefulStop();
    test:assertEquals(count, 1, "SSL topic did not receive the expected number of messages");
}

@test:Config {
    groups: ["ssl", "secure"]
}
isolated function testSSLWithCertKeyConfiguration() returns error? {
    lock {
        sslWithCertKeyReceivedMessageCount = 0;
    }

    Listener sslListener = check new (BROKER_SSL_URL, {
        secureSocket: {
            cert: SERVER_CERT_PATH,
            key: {
                certFile: CLIENT_CERT_PATH,
                keyFile: CLIENT_KEY_PATH
            }
        }
    });

    Service consumerSvc = @ServiceConfig {
        queueName: "ssl-certkey-queue"
    } service object {
        remote function onMessage(Message message) returns error? {
            lock {
                sslWithCertKeyReceivedMessageCount += 1;
            }
        }
    };

    check sslListener.attach(consumerSvc, "ssl-certkey-service");
    check sslListener.start();

    runtime:sleep(1);

    check sendToQueue(BROKER_SSL_URL, "ssl-certkey-queue", "Hello from SSL with CertKey");

    runtime:sleep(2);

    int count = 0;
    lock {
        count = sslWithCertKeyReceivedMessageCount;
    }
    check sslListener.gracefulStop();
    test:assertEquals(count, 1, "SSL CertKey queue did not receive the expected number of messages");
}

isolated int sslTransactionsMsgCount = 0;

@test:Config {
    groups: ["ssl", "secure", "transaction"]
}
isolated function testSSLWithTransactions() returns error? {
    lock {
        sslTransactionsMsgCount = 0;
    }

    Listener sslListener = check new (BROKER_SSL_URL, {
        secureSocket: {
            cert: SERVER_CERT_PATH,
            key: {
                path: CLIENT_KEYSTORE_PATH,
                password: KEYSTORE_PASSWORD,
                format: PKCS12
            }
        }
    });

    Service consumerSvc = @ServiceConfig {
        sessionAckMode: SESSION_TRANSACTED,
        queueName: "ssl-trx-queue"
    } service object {
        isolated remote function onMessage(Message message, Caller caller) returns error? {
            lock {
                sslTransactionsMsgCount += 1;
            }
            check caller->'commit();
        }
    };

    check sslListener.attach(consumerSvc, "ssl-trx-service");
    check sslListener.start();

    runtime:sleep(1);

    check sendToQueue(BROKER_SSL_URL, "ssl-trx-queue", "SSL transaction message");

    runtime:sleep(2);

    int count = 0;
    lock {
        count = sslTransactionsMsgCount;
    }
    check sslListener.gracefulStop();
    test:assertEquals(count, 1, "SSL transaction queue did not receive the expected number of messages");
}

isolated int sslClientAckMsgCount = 0;

@test:Config {
    groups: ["ssl", "secure"]
}
isolated function testSSLWithClientAcknowledge() returns error? {
    lock {
        sslClientAckMsgCount = 0;
    }

    Listener sslListener = check new (BROKER_SSL_URL, {
        secureSocket: {
            cert: SERVER_CERT_PATH,
            key: {
                path: CLIENT_KEYSTORE_PATH,
                password: KEYSTORE_PASSWORD,
                format: PKCS12
            }
        }
    });

    Service consumerSvc = @ServiceConfig {
        sessionAckMode: CLIENT_ACKNOWLEDGE,
        queueName: "ssl-client-ack-queue"
    } service object {
        remote function onMessage(Message message, Caller caller) returns error? {
            lock {
                sslClientAckMsgCount += 1;
            }
            check caller->acknowledge(message);
        }
    };

    check sslListener.attach(consumerSvc, "ssl-client-ack-service");
    check sslListener.start();

    runtime:sleep(1);

    check sendToQueue(BROKER_SSL_URL, "ssl-client-ack-queue", "SSL client ack message");

    runtime:sleep(2);

    int count = 0;
    lock {
        count = sslClientAckMsgCount;
    }
    check sslListener.gracefulStop();
    test:assertEquals(count, 1, "SSL client ack queue did not receive the expected number of messages");
}

isolated int sslSelectorMsgCount = 0;

@test:Config {
    groups: ["ssl", "secure"]
}
isolated function testSSLWithMessageSelector() returns error? {
    lock {
        sslSelectorMsgCount = 0;
    }

    Listener sslListener = check new (BROKER_SSL_URL, {
        secureSocket: {
            cert: SERVER_CERT_PATH,
            key: {
                path: CLIENT_KEYSTORE_PATH,
                password: KEYSTORE_PASSWORD,
                format: PKCS12
            }
        }
    });

    Service consumerSvc = @ServiceConfig {
        queueName: "ssl-selector-queue",
        messageSelector: "priority = 'high'"
    } service object {
        remote function onMessage(Message message) returns error? {
            lock {
                sslSelectorMsgCount += 1;
            }
        }
    };

    check sslListener.attach(consumerSvc, "ssl-selector-service");
    check sslListener.start();

    runtime:sleep(1);

    check sendToQueueWithProperties(BROKER_SSL_URL, "ssl-selector-queue", "Low priority",
        {priority: "low"});
    check sendToQueueWithProperties(BROKER_SSL_URL, "ssl-selector-queue", "High priority",
        {priority: "high"});
    check sendToQueueWithProperties(BROKER_SSL_URL, "ssl-selector-queue", "Medium priority",
        {priority: "medium"});

    runtime:sleep(2);

    int count = 0;
    lock {
        count = sslSelectorMsgCount;
    }
    check sslListener.gracefulStop();
    test:assertEquals(count, 1, "SSL selector queue should receive only messages matching selector");
}

isolated int sslDurableTopicMsgCount = 0;

@test:Config {
    groups: ["ssl", "secure"]
}
isolated function testSSLWithDurableTopic() returns error? {

    Listener sslListener = check new (BROKER_SSL_URL, {
        secureSocket: {
            cert: SERVER_CERT_PATH,
            key: {
                path: CLIENT_KEYSTORE_PATH,
                password: KEYSTORE_PASSWORD,
                format: PKCS12
            }
        }
    });

    Service consumerSvc = @ServiceConfig {
        topicName: "ssl-durable-topic",
        consumerType: DURABLE,
        subscriberName: "ssl-durable-sub"
    } service object {
        remote function onMessage(Message message) returns error? {
            lock {
                sslDurableTopicMsgCount += 1;
            }
        }
    };

    check sslListener.attach(consumerSvc, "ssl-durable-topic-service");
    check sslListener.start();

    runtime:sleep(2);

    check sendToTopic(BROKER_SSL_URL, "ssl-durable-topic", "Hello SSL durable subscriber");

    runtime:sleep(2);

    int count = 0;
    lock {
        count = sslDurableTopicMsgCount;
    }
    check sslListener.gracefulStop();
    test:assertEquals(count, 1, "SSL durable topic did not receive the expected number of messages");
}

isolated int sslExclusiveMsgCount = 0;

@test:Config {
    groups: ["ssl", "secure"]
}
isolated function testSSLWithExclusiveConsumer() returns error? {
    lock {
        sslExclusiveMsgCount = 0;
    }

    Listener sslListener = check new (BROKER_SSL_URL, {
        secureSocket: {
            cert: SERVER_CERT_PATH,
            key: {
                path: CLIENT_KEYSTORE_PATH,
                password: KEYSTORE_PASSWORD,
                format: PKCS12
            }
        }
    });

    Service consumerSvc = @ServiceConfig {
        queueName: "ssl-exclusive-queue",
        exclusive: true
    } service object {
        remote function onMessage(Message message) returns error? {
            lock {
                sslExclusiveMsgCount += 1;
            }
        }
    };

    check sslListener.attach(consumerSvc, "ssl-exclusive-service");
    check sslListener.start();

    runtime:sleep(1);

    check sendToQueue(BROKER_SSL_URL, "ssl-exclusive-queue", "Exclusive SSL consumer message");

    runtime:sleep(2);

    int count = 0;
    lock {
        count = sslExclusiveMsgCount;
    }
    check sslListener.gracefulStop();
    test:assertEquals(count, 1, "SSL exclusive queue did not receive the expected number of messages");
}

isolated int sslAuthMsgCount = 0;

@test:Config {
    groups: ["ssl", "secure", "auth"]
}
isolated function testSSLWithAuthentication() returns error? {
    lock {
        sslAuthMsgCount = 0;
    }

    Listener sslListener = check new (BROKER_SSL_URL, {
        username: BROKER_USERNAME,
        password: BROKER_PASSWORD,
        secureSocket: {
            cert: SERVER_CERT_PATH,
            key: {
                path: CLIENT_KEYSTORE_PATH,
                password: KEYSTORE_PASSWORD,
                format: PKCS12
            }
        }
    });

    Service consumerSvc = @ServiceConfig {
        queueName: "ssl-auth-queue"
    } service object {
        remote function onMessage(Message message) returns error? {
            lock {
                sslAuthMsgCount += 1;
            }
        }
    };

    check sslListener.attach(consumerSvc, "ssl-auth-service");
    check sslListener.start();

    runtime:sleep(1);

    check sendToQueue(BROKER_SSL_URL, "ssl-auth-queue", "SSL with authentication");

    runtime:sleep(2);

    int count = 0;
    lock {
        count = sslAuthMsgCount;
    }
    check sslListener.gracefulStop();
    test:assertEquals(count, 1, "SSL auth queue did not receive the expected number of messages");
}

@test:Config {
    groups: ["ssl", "secure"]
}
isolated function testSSLQueueWithJksKeyStore() returns error? {
    lock {
        sslJksKeyStoreMsgCount = 0;
    }

    Listener sslListener = check new (BROKER_SSL_URL, {
        secureSocket: {
            cert: SERVER_CERT_PATH,
            key: {
                path: CLIENT_KEYSTORE_JKS_PATH,
                password: KEYSTORE_PASSWORD,
                format: JKS
            }
        }
    });

    Service consumerSvc = @ServiceConfig {
        queueName: "ssl-jks-keystore-queue"
    } service object {
        remote function onMessage(Message message) returns error? {
            lock {
                sslJksKeyStoreMsgCount += 1;
            }
        }
    };

    check sslListener.attach(consumerSvc, "ssl-jks-keystore-service");
    check sslListener.start();

    runtime:sleep(1);

    check sendToQueue(BROKER_SSL_URL, "ssl-jks-keystore-queue", "Hello from SSL queue with JKS keystore");

    runtime:sleep(2);

    int count = 0;
    lock {
        count = sslJksKeyStoreMsgCount;
    }
    check sslListener.gracefulStop();
    test:assertEquals(count, 1, "SSL JKS keystore queue did not receive the expected number of messages");
}

@test:Config {
    groups: ["ssl", "secure"]
}
isolated function testSSLWithTrustStoreRecordConfiguration() returns error? {
    lock {
        sslTrustStoreRecordMsgCount = 0;
    }

    Listener sslListener = check new (BROKER_SSL_URL, {
        secureSocket: {
            cert: {
                path: CLIENT_TRUSTSTORE_PATH,
                password: KEYSTORE_PASSWORD,
                format: PKCS12
            },
            key: {
                path: CLIENT_KEYSTORE_PATH,
                password: KEYSTORE_PASSWORD,
                format: PKCS12
            }
        }
    });

    Service consumerSvc = @ServiceConfig {
        queueName: "ssl-truststore-record-queue"
    } service object {
        remote function onMessage(Message message) returns error? {
            lock {
                sslTrustStoreRecordMsgCount += 1;
            }
        }
    };

    check sslListener.attach(consumerSvc, "ssl-truststore-record-service");
    check sslListener.start();

    runtime:sleep(1);

    check sendToQueue(BROKER_SSL_URL, "ssl-truststore-record-queue", "Hello from SSL queue with TrustStore record");

    runtime:sleep(2);

    int count = 0;
    lock {
        count = sslTrustStoreRecordMsgCount;
    }
    check sslListener.gracefulStop();
    test:assertEquals(count, 1, "SSL TrustStore-record queue did not receive the expected number of messages");
}
