import ballerina/io;
import ballerinax/activemq.classic;

configurable string brokerUrl = "tcp://localhost:61616";
configurable string username = "admin";
configurable string password = ?;

const string ORDERS_QUEUE = "examples.tx.orders.queue";
const string SHIPMENTS_QUEUE = "examples.tx.shipments.queue";

public function main() returns error? {
    classic:MessageProducer producer = check new (brokerUrl, username = username, password = password,
        transacted = true);

    // 1. Both orders are delivered together when the block commits.
    transaction {
        check producer->send("ORD-1001", {queueName: ORDERS_QUEUE});
        check producer->send("ORD-1002", {queueName: ORDERS_QUEUE});
        check commit;
    }
    io:println("Placed ORD-1001 and ORD-1002");

    // 2. The block fails before it commits, so the order it sent is discarded.
    boolean paymentApproved = false;
    transaction {
        check producer->send("ORD-1003", {queueName: ORDERS_QUEUE});
        if !paymentApproved {
            fail error("payment declined for ORD-1003");
        }
        check commit;
    } on fail error e {
        io:println("Rolled back: ", e.message());
    }

    // 3. Each order is taken from its queue and a shipment is sent in the same block. If the block fails
    // before it commits, neither happens. The commit isn't atomic: the send commits first, so if the
    // receive's commit then fails, the shipment is already sent and the order goes back to its queue. It
    // may then be delivered and shipped again, depending on the redelivery policy. This example exits on a
    // commit error rather than retrying. Make shipping safe to repeat.
    classic:MessageConsumer orders = check new (brokerUrl, username = username, password = password,
        ackMode = classic:SESSION_TRANSACTED, destination = {queueName: ORDERS_QUEUE});
    boolean drained = false;
    while !drained {
        transaction {
            record {|*classic:Message; string payload;|}? 'order = check orders->receive(2000);
            if 'order is () {
                drained = true;
            } else {
                check producer->send("SHIP " + 'order.payload, {queueName: SHIPMENTS_QUEUE});
                io:println("Shipped ", 'order.payload);
            }
            check commit;
        }
    }
    check orders->close();
    check producer->close();

    // Only the committed orders reached the shipments queue.
    classic:MessageConsumer shipments = check new (brokerUrl, username = username, password = password,
        destination = {queueName: SHIPMENTS_QUEUE});
    record {|*classic:Message; string payload;|}? shipment = check shipments->receive(2000);
    while shipment !is () {
        io:println("Shipment queued: ", shipment.payload);
        shipment = check shipments->receive(1000);
    }
    check shipments->close();
}
