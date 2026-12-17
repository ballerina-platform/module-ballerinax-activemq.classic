# Transactions

Uses Ballerina `transaction` blocks with a transacted `classic:MessageProducer` and a
`SESSION_TRANSACTED` `classic:MessageConsumer`, so messages are sent and received all together or
not at all.

## Prerequisites

Start a local ActiveMQ broker (see [examples/README.md](../README.md)), then:

```bash
bal run
```

## What it does

* Sends two orders inside one `transaction` block. Both are delivered when the block commits.
* Sends a third order in a block that fails before it commits. The block rolls back and the order
  is discarded, so it never reaches the queue.
* Moves each order to a shipments queue: inside one block it receives the order and sends the
  shipment. If the block failed, the order would go back to its queue and no shipment would be sent.
* Prints what reached the shipments queue: only the two committed orders.

Expected output:

```text
Placed ORD-1001 and ORD-1002
Rolled back: payment declined for ORD-1003
Shipped ORD-1001
Shipped ORD-1002
Shipment queued: SHIP ORD-1001
Shipment queued: SHIP ORD-1002
```

## Good to know

* A transacted producer can only send inside a `transaction` block.
* The commit covers ActiveMQ only. It isn't atomic with a database or another broker, so make the
  work safe to repeat. See the [Transactions](../../README.md#7-transactions) section of the main
  README for the full rules.
