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

import ballerina/test;
import ballerina/time;

// How messages convert between Ballerina and JMS: types a Ballerina sender can't produce, binding failures,
// and the send options with special values.

isolated function receiveOne(string queueName) returns Message|error {
    MessageConsumer consumer = check new (brokerUrl,
        username = username, password = password, destination = {queueName});
    Message? received = check consumer->receive(5000);
    check consumer->close();
    return received ?: error("no message arrived on " + queueName);
}

isolated function sendOne(string queueName, anydata payload, *SendOptions options) returns error? {
    MessageProducer producer = check new (brokerUrl, username = username, password = password);
    Error? sent = producer->send(payload, {queueName}, options);
    check producer->close();
    return sent;
}

@test:Config {
    groups: ["integration", "dataBinding"]
}
function testJavaOnlyPropertyTypesAreReceived() returns error? {
    string queueName = "it.mapping.javaprops.queue";
    check drainQueue(queueName);
    check sendMessageWithJavaOnlyPropertyTypes(brokerUrl, queueName, "java props");

    Message received = check receiveOne(queueName);
    map<Property> properties = received.properties ?: {};
    test:assertEquals(properties["shortProp"], 7, "a short property should arrive as an int");
    test:assertEquals(properties["floatProp"], 1.5, "a float property should arrive as a float");
    test:assertFalse(properties.hasKey("traceparent"), "another tracer's trace context should not be passed on");
}

@test:Config {
    groups: ["integration", "dataBinding"]
}
function testMapMessageWithJavaOnlyTypesIsReceived() returns error? {
    string queueName = "it.mapping.javamap.queue";
    check drainQueue(queueName);
    check sendMapMessageWithJavaOnlyTypes(brokerUrl, queueName);

    Message received = check receiveOne(queueName);
    test:assertTrue(received.payload is map<Property>, "a MapMessage should arrive as a map");
    map<Property> payload = <map<Property>>received.payload;
    test:assertEquals(payload["intEntry"], 42);
    test:assertEquals(payload["shortEntry"], 7);
    test:assertEquals(payload["floatEntry"], 1.5);
    test:assertFalse(payload.hasKey("charEntry"), "a char entry has no Property type and should be dropped");
}

@test:Config {
    groups: ["integration", "dataBinding"]
}
function testMapPayloadKeepsEveryPropertyType() returns error? {
    string queueName = "it.mapping.maptypes.queue";
    check drainQueue(queueName);
    byte smallByte = 200;
    map<Property> sent = {text: "a", whole: 1, fraction: 2.5, flag: true, small: smallByte, bytes: [1, 2, 3]};
    check sendOne(queueName, sent);

    Message received = check receiveOne(queueName);
    test:assertEquals(received.payload, sent, "every Property type should survive a MapMessage round trip");
}

@test:Config {
    groups: ["integration", "dataBinding"]
}
function testMapMessageCannotBindToString() returns error? {
    string queueName = "it.mapping.maptostring.queue";
    check drainQueue(queueName);
    check sendOne(queueName, {key: "value"});

    MessageConsumer consumer = check new (brokerUrl,
        username = username, password = password, destination = {queueName});
    record {|*Message; string payload;|}|Error? received = consumer->receive(5000);
    check consumer->close();
    test:assertTrue(received is Error, "a MapMessage should not bind to a string payload");
    if received is Error {
        test:assertTrue(received.message().includes("Cannot bind MapMessage"), received.message());
    }
}

@test:Config {
    groups: ["integration", "dataBinding"]
}
function testBytesMessageCannotBindToRecordOrString() returns error? {
    string queueName = "it.mapping.bytesmismatch.queue";
    check drainQueue(queueName);
    MessageConsumer consumer = check new (brokerUrl,
        username = username, password = password, destination = {queueName},
        ackMode = CLIENT_ACKNOWLEDGE);

    check sendBytesToQueue(brokerUrl, queueName, "{\"id\": 1}".toBytes());
    record {|*Message; record {|int id;|} payload;|}|Error? asRecord = consumer->receive(5000);
    test:assertTrue(asRecord is Error, "a BytesMessage should not bind to a record payload");
    if asRecord is Error {
        test:assertTrue(asRecord.message().includes("Use MapMessage"), asRecord.message());
    }

    check sendBytesToQueue(brokerUrl, queueName, "text".toBytes());
    record {|*Message; string payload;|}|Error? asString = consumer->receive(5000);
    test:assertTrue(asString is Error, "a BytesMessage should not bind to a string payload");
    if asString is Error {
        test:assertTrue(asString.message().includes("Use TextMessage"), asString.message());
    }
    check consumer->close();
}

@test:Config {
    groups: ["integration", "dataBinding"]
}
function testJsonBytesConversionFailureExplainsWhy() returns error? {
    string queueName = "it.mapping.jsonconvert.queue";
    check drainQueue(queueName);
    check sendBytesToQueue(brokerUrl, queueName, "[\"not a number\"]".toBytes());

    MessageConsumer consumer = check new (brokerUrl,
        username = username, password = password, destination = {queueName});
    record {|*Message; int[] payload;|}|Error? received = consumer->receive(5000);
    check consumer->close();
    test:assertTrue(received is Error, "a JSON string array should not bind to int[]");
    if received is Error {
        test:assertTrue(received.message().startsWith("Data binding failed: "), received.message());
        test:assertTrue(received.message().includes("int"), "the reason should name the expected type: "
            + received.message());
    }
}

@test:Config {
    groups: ["integration", "dataBinding"]
}
function testTextCannotBindToXmlElement() returns error? {
    string queueName = "it.mapping.texttoelement.queue";
    check drainQueue(queueName);
    check sendOne(queueName, "just text");

    MessageConsumer consumer = check new (brokerUrl,
        username = username, password = password, destination = {queueName});
    record {|*Message; xml:Element payload;|}|Error? received = consumer->receive(5000);
    check consumer->close();
    test:assertTrue(received is Error, "a text item should not bind to xml:Element");
    if received is Error {
        test:assertTrue(received.message().includes("Cannot bind XML payload"), received.message());
    }
}

@test:Config {
    groups: ["integration", "dataBinding"]
}
function testXmlWithDoctypeIsParsedAsDocument() returns error? {
    string queueName = "it.mapping.doctype.queue";
    check drainQueue(queueName);
    check sendOne(queueName, "<!DOCTYPE note><note>hi</note>");

    MessageConsumer consumer = check new (brokerUrl,
        username = username, password = password, destination = {queueName});
    record {|*Message; xml payload;|}? received = check consumer->receive(5000);
    check consumer->close();
    test:assertTrue(received is Message, "should receive the sent message");
    if received is Message {
        test:assertEquals(received.payload, xml `<note>hi</note>`, "a body with a DOCTYPE should parse as a document");
    }
}

@test:Config {
    groups: ["integration"]
}
function testZeroExpiryNeverExpires() returns error? {
    string queueName = "it.mapping.zeroexpiry.queue";
    check drainQueue(queueName);
    check sendOne(queueName, "keeps", expiry = 0);

    Message received = check receiveOne(queueName);
    test:assertEquals(received.expiry, (), "an expiry of 0 should send a message that doesn't expire");
}

@test:Config {
    groups: ["integration"]
}
function testPastExpiryIsNotDelivered() returns error? {
    string queueName = "it.mapping.pastexpiry.queue";
    check drainQueue(queueName);
    [int, decimal] now = time:utcNow();
    int anHourAgo = (now[0] - 3600) * 1000;
    check sendOne(queueName, "expired", expiry = anHourAgo);

    MessageConsumer consumer = check new (brokerUrl,
        username = username, password = password, destination = {queueName});
    Message? received = check consumer->receive(2000);
    check consumer->close();
    test:assertEquals(received, (), "a message whose expiry has passed should not be delivered");
}

@test:Config {
    groups: ["integration"]
}
function testTemporaryTopicReplyTo() returns error? {
    string queueName = "it.mapping.temptopic.queue";
    check drainQueue(queueName);
    check sendOne(queueName, "reply to a temporary topic", replyTo = {topicName: "", temporary: true});

    Message received = check receiveOne(queueName);
    test:assertTrue(received.replyTo is Topic, "replyTo should be a topic");
    if received.replyTo is Topic {
        Topic replyTo = <Topic>received.replyTo;
        test:assertTrue(replyTo.temporary, "replyTo should be a temporary topic");
        test:assertTrue(replyTo.topicName.length() > 0, "the broker should name the temporary topic");
    }
}

@test:Config {
    groups: ["integration"]
}
function testNonTransactedConsumerCannotCommitOrRollback() returns error? {
    MessageConsumer consumer = check new (brokerUrl,
        username = username, password = password, destination = {queueName: "it.mapping.notx.queue"});
    Error? committed = consumer->'commit();
    Error? rolledBack = consumer->'rollback();
    check consumer->close();
    test:assertTrue(committed is Error, "commit should fail on a non-transacted consumer");
    test:assertTrue(rolledBack is Error, "rollback should fail on a non-transacted consumer");
}

@test:Config {
    groups: ["integration"]
}
function testClosedConsumerRejectsReceiveAndAcknowledge() returns error? {
    string queueName = "it.mapping.closedconsumer.queue";
    check drainQueue(queueName);
    check sendOne(queueName, "ack me later");
    MessageConsumer consumer = check new (brokerUrl,
        username = username, password = password, destination = {queueName},
        ackMode = CLIENT_ACKNOWLEDGE);
    Message? received = check consumer->receive(5000);
    check consumer->close();
    test:assertTrue(received is Message, "should receive the sent message");

    Message?|Error afterClose = consumer->receive(100);
    test:assertTrue(afterClose is Error, "receive should fail on a closed consumer");
    if received is Message {
        Error? acknowledged = consumer->acknowledge(received);
        test:assertTrue(acknowledged is Error, "acknowledge should fail on a closed consumer");
    }
    check drainQueue(queueName);
}

@test:Config {
    groups: ["integration"]
}
function testAcknowledgingAMessageNotReceivedIsANoOp() returns error? {
    MessageConsumer consumer = check new (brokerUrl,
        username = username, password = password, destination = {queueName: "it.mapping.notreceived.queue"},
        ackMode = CLIENT_ACKNOWLEDGE);
    Error? acknowledged = consumer->acknowledge({payload: "built here"});
    check consumer->close();
    test:assertEquals(acknowledged, (), "a message the consumer didn't receive has nothing to acknowledge");
}

type BinaryFormatMessage record {|
    *Message;
    "binary" format?;
|};

type CorrelatedMessage record {|
    *Message;
    string correlationId;
|};

type StringPropertiesMessage record {|
    *Message;
    map<string> properties?;
|};

type FourByteMessage record {|
    *Message;
    byte[4] payload;
|};

@test:Config {
    groups: ["integration", "dataBinding"]
}
function testNarrowedFieldsAreChecked() returns error? {
    string queueName = "it.mapping.narrowedfields.queue";
    check drainQueue(queueName);
    MessageConsumer consumer = check new (brokerUrl,
        username = username, password = password, destination = {queueName});

    check sendOne(queueName, "text");
    BinaryFormatMessage|Error? wrongFormat = consumer->receive(5000);
    test:assertTrue(wrongFormat is Error, "a text message should not bind to a \"binary\" format");
    if wrongFormat is Error {
        test:assertTrue(wrongFormat.message().includes("Cannot bind field 'format'"), wrongFormat.message());
    }

    check sendOne(queueName, "text");
    CorrelatedMessage|Error? notCorrelated = consumer->receive(5000);
    test:assertTrue(notCorrelated is Error, "a required field the message has no value for should be an error");
    if notCorrelated is Error {
        test:assertTrue(notCorrelated.message().includes("required field 'correlationId'"), notCorrelated.message());
    }

    check sendOne(queueName, "text", correlationId = "c-1", properties = {region: "eu"});
    StringPropertiesMessage? narrowed = check consumer->receive(5000);
    map<string>? properties = narrowed?.properties;
    test:assertEquals(properties, {region: "eu"});
    check consumer->close();
}

@test:Config {
    groups: ["integration", "dataBinding"]
}
function testFixedLengthBytesPayload() returns error? {
    string queueName = "it.mapping.fixedbytes.queue";
    check drainQueue(queueName);
    MessageConsumer consumer = check new (brokerUrl,
        username = username, password = password, destination = {queueName});

    check sendBytesToQueue(brokerUrl, queueName, [1, 2, 3, 200]);
    FourByteMessage? exact = check consumer->receive(5000);
    test:assertEquals(exact?.payload, [1, 2, 3, 200]);

    byte[][] otherLengths = [[1, 2], [1, 2, 3, 4, 5, 6]];
    foreach byte[] body in otherLengths {
        check sendBytesToQueue(brokerUrl, queueName, body);
        FourByteMessage|Error? received = consumer->receive(5000);
        test:assertTrue(received is Error, string `${body.length()} bytes should not bind to byte[4]`);
    }
    check consumer->close();
}

@test:Config {
    groups: ["integration", "dataBinding"]
}
function testReadOnlyMessageIsImmutable() returns error? {
    string queueName = "it.mapping.readonly.queue";
    check drainQueue(queueName);
    check sendOne(queueName, {key: "value"}, correlationId = "before", properties = {region: "eu"});
    MessageConsumer consumer = check new (brokerUrl,
        username = username, password = password, destination = {queueName}, ackMode = CLIENT_ACKNOWLEDGE);

    (Message & readonly)? received = check consumer->receive(5000);
    if received is () {
        return error("no message arrived");
    }
    test:assertEquals(received.payload, {key: "value"});
    Message asMutable = received;
    error? change = trap setCorrelationId(asMutable, "after");
    test:assertTrue(change is error, "a read-only message should not be changeable");
    test:assertEquals(received.correlationId, "before");
    // The record still refers to its JMS message.
    check consumer->acknowledge(received);
    check consumer->close();

    MessageConsumer again = check new (brokerUrl,
        username = username, password = password, destination = {queueName});
    Message? left = check again->receive(1000);
    check again->close();
    test:assertTrue(left is (), "the acknowledged message should not be redelivered");
}

function setCorrelationId(Message message, string correlationId) {
    message.correlationId = correlationId;
}

@test:Config {
    groups: ["integration", "dataBinding"]
}
function testSendUsesAnEditedDestinationName() returns error? {
    string original = "it.mapping.originaldest.queue";
    string edited = "it.mapping.editeddest.queue";
    check drainQueue(original);
    check drainQueue(edited);
    check sendOne(original, "first");
    Destination? destination = (check receiveOne(original)).destination;
    if destination !is Queue {
        return error("the message should have come from a queue");
    }

    destination.queueName = edited;
    MessageProducer producer = check new (brokerUrl, username = username, password = password);
    check producer->send("second", destination);
    check producer->close();

    Message received = check receiveOne(edited);
    test:assertEquals(received.payload, "second".toBytes());
}
