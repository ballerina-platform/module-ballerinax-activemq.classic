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

import ballerina/test;

@test:Config {
    groups: ["service", "validations"]
}
isolated function testAnnotationNotFound() returns error? {
    Service svc = service object {
        remote function onMessage(Message message, Caller caller) returns error? {
        }
    };
    Error? result = activemqListener.attach(svc);
    test:assertTrue(result is Error);
    if result is Error {
        test:assertEquals(
                result.message(),
                "Failed to attach service to listener: Service configuration annotation is required.",
                "Invalid error message received");
    }
}

@test:Config {
    groups: ["service", "validations"]
}
isolated function testSvcWithResourceMethods() returns error? {
    Service svc = @ServiceConfig {
        sessionAckMode: CLIENT_ACKNOWLEDGE,
        queueName: "test-svc-attach"
    } service object {

        resource function get .() returns error? {
        }

        remote function onMessage(Message message, Caller caller) returns error? {
        }
    };
    Error? result = activemqListener.attach(svc);
    test:assertTrue(result is Error);
    if result is Error {
        test:assertEquals(
                result.message(),
                "Failed to attach service to listener: ActiveMQ service cannot have resource methods.",
                "Invalid error message received");
    }
}

@test:Config {
    groups: ["service", "validations"]
}
isolated function testSvcWithNoRemoteMethods() returns error? {
    Service svc = @ServiceConfig {
        sessionAckMode: CLIENT_ACKNOWLEDGE,
        queueName: "test-svc-attach"
    } service object {};
    Error? result = activemqListener.attach(svc);
    test:assertTrue(result is Error);
    if result is Error {
        test:assertEquals(
                result.message(),
                "Failed to attach service to listener: ActiveMQ service must have exactly one or two remote methods.",
                "Invalid error message received");
    }
}

@test:Config {
    groups: ["service", "validations"]
}
isolated function testSvcWithInvalidRemoteMethod() returns error? {
    Service svc = @ServiceConfig {
        sessionAckMode: CLIENT_ACKNOWLEDGE,
        queueName: "test-svc-attach"
    } service object {

        remote function onRequest(Message message, Caller caller) returns error? {
        }
    };
    Error? result = activemqListener.attach(svc);
    test:assertTrue(result is Error);
    if result is Error {
        test:assertEquals(
                result.message(),
                "Failed to attach service to listener: Invalid remote method name: onRequest.",
                "Invalid error message received");
    }
}

@test:Config {
    groups: ["service", "validations"]
}
isolated function testSvcWithInvalidOnMessageParams() returns error? {
    Service svc = @ServiceConfig {
        queueName: "test-svc-params"
    } service object {
        remote function onMessage(Caller caller) returns error? {
        }
    };
    Error? result = activemqListener.attach(svc);
    test:assertTrue(result is Error);
    if result is Error {
        test:assertTrue(result.message().includes("Required parameter 'classic:Message' cannot be found"),
                "Expected error about missing Message parameter");
    }
}

@test:Config {
    groups: ["service", "validations"]
}
isolated function testSvcWithOnlyOnError() returns error? {
    Service svc = @ServiceConfig {
        queueName: "test-svc-only-onerror"
    } service object {
        remote function onError(Error err) returns error? {
        }
    };
    Error? result = activemqListener.attach(svc);
    test:assertTrue(result is Error);
    if result is Error {
        test:assertEquals(
                result.message(),
                "Failed to attach service to listener: ActiveMQ service must declare an 'onMessage' remote method.",
                "Invalid error message received");
    }
}

@test:Config {
    groups: ["service", "validations"]
}
isolated function testSvcWithInvalidOnErrorParams() returns error? {
    Service svc = @ServiceConfig {
        queueName: "test-svc-error"
    } service object {
        remote function onMessage(Message message) returns error? {
        }

        remote function onError(Message message) returns error? {
        }
    };
    Error? result = activemqListener.attach(svc);
    test:assertTrue(result is Error);
    if result is Error {
        test:assertTrue(result.message().includes("onError method parameter must be of type 'classic:Error'"),
                "Expected error about invalid onError parameter");
    }
}

@test:Config {
    groups: ["service", "validations"]
}
isolated function testSvcWithRequiredFieldOptionalOnMessage() returns error? {
    Service svc = @ServiceConfig {
        queueName: "test-svc-required-field"
    } service object {
        remote function onMessage(record {|*Message; string payload; string correlationId;|} message)
                returns error? {
        }
    };
    Error? result = activemqListener.attach(svc);
    test:assertTrue(result is Error);
    if result is Error {
        test:assertTrue(
                result.message().includes("onMessage method parameters must be of type 'classic:Message'"),
                "Expected error about an incompatible onMessage parameter type");
    }
}

@test:Config {
    groups: ["service", "validations"]
}
isolated function testSvcWithExtraRequiredFieldOnMessage() returns error? {
    Service svc = @ServiceConfig {
        queueName: "test-svc-extra-required-field"
    } service object {
        remote function onMessage(record {|*Message; string payload; string extra;|} message)
                returns error? {
        }
    };
    Error? result = activemqListener.attach(svc);
    test:assertTrue(result is Error);
    if result is Error {
        test:assertTrue(
                result.message().includes("onMessage method parameters must be of type 'classic:Message'"),
                "Expected error about an incompatible onMessage parameter type");
    }
}

@test:Config {
    groups: ["service", "validations"]
}
isolated function testSvcWithEmptyQueueName() returns error? {
    Service svc = @ServiceConfig {
        queueName: ""
    } service object {
        remote function onMessage(Message message) returns error? {
            _ = message;
        }
    };
    Error? result = activemqListener.attach(svc);
    test:assertTrue(result is Error, "attaching a service with an empty queue name should return an Error, not panic");
    if result is Error {
        test:assertEquals(
                result.message(),
                "Failed to attach service to listener: Invalid destination name: a non-empty name is required",
                "Invalid error message received");
    }
}

@test:Config {
    groups: ["service", "validations"]
}
isolated function testSvcWithEmptyTopicName() returns error? {
    Service svc = @ServiceConfig {
        topicName: ""
    } service object {
        remote function onMessage(Message message) returns error? {
            _ = message;
        }
    };
    Error? result = activemqListener.attach(svc);
    test:assertTrue(result is Error);
    if result is Error {
        test:assertEquals(result.message(),
                "Failed to attach service to listener: Invalid destination name: a non-empty name is required");
    }
}

@test:Config {
    groups: ["service", "validations"]
}
isolated function testSvcWithTooManyParams() returns error? {
    Service threeParams = @ServiceConfig {
        queueName: "test-svc-onmessage-params"
    } service object {
        remote function onMessage(Message message, Caller caller, string extra) returns error? {
            _ = message;
            _ = caller;
            _ = extra;
        }
    };
    Error? onMessageResult = activemqListener.attach(threeParams);
    test:assertEquals(onMessageResult is Error ? onMessageResult.message() : "attached", "Failed to attach service to "
            + "listener: onMessage method can only have either one or two parameters.");

    Service twoErrors = @ServiceConfig {
        queueName: "test-svc-onerror-params"
    } service object {
        remote function onMessage(Message message) returns error? {
            _ = message;
        }

        remote function onError(Error err, Error extra) returns error? {
            _ = err.message();
            _ = extra.message();
        }
    };
    Error? onErrorResult = activemqListener.attach(twoErrors);
    test:assertEquals(onErrorResult is Error ? onErrorResult.message() : "attached", "Failed to attach service to "
            + "listener: onError method must have exactly one parameter of type 'classic:Error'.");
}

@test:Config {
    groups: ["service", "validations"]
}
isolated function testDetachServiceThatWasNeverAttached() returns error? {
    Service svc = @ServiceConfig {
        queueName: "test-svc-never-attached"
    } service object {
        remote function onMessage(Message message) returns error? {
            _ = message;
        }
    };
    Error? result = activemqListener.detach(svc);
    test:assertEquals(result is Error ? result.message() : "detached",
            "Could not find the native ActiveMQ message receiver");
}
