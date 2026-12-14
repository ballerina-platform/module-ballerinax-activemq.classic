module io.ballerina.lib.activemq {
    requires io.ballerina.runtime;
    requires io.ballerina.stdlib.crypto;
    requires jakarta.messaging;
    requires activemq.client;
    requires java.logging;
    requires java.transaction.xa;
    // Provided by the Ballerina runtime.
    requires static io.opentelemetry.api;
}
