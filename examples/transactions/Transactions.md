# Transactions

Uses Ballerina `transaction` blocks with a transacted `classic:MessageProducer` and a
`SESSION_TRANSACTED` `classic:MessageConsumer`. A block that fails before it commits discards its sends
and hands back its receives.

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
  shipment. If the block fails before it commits, the order goes back to its queue and no shipment
  is sent.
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
* The commit isn't atomic. The block commits its sessions one after another, senders first, so if
  the receive's commit fails after the send's has succeeded, the shipment is sent and the order goes
  back to its queue, so it may be delivered and shipped again, depending on the redelivery policy.
  The example exits on a commit error rather than retrying. It isn't atomic with a database or another broker either, so make the work safe
  to repeat. See the [Transactions](../../README.md#7-transactions) section of the main
  README for the full rules.
