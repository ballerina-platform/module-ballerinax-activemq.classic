# Changelog

This file contains all the notable changes done to the Ballerina ActiveMQ Classic package through the releases.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Added an `examples/` directory with four runnable examples: sending to a queue, pull-receiving
  from a queue, consuming via a `Listener`/`Service`, and sending and receiving in `transaction` blocks.
- Extended typed payload data binding to `Listener`/`Service`'s `onMessage`: its parameter can now
  narrow `Message`'s `payload` field to a specific type (e.g.
  `record {|*classic:Message; string payload;|}`), the same way `MessageConsumer.receive()`
  already worked. A plain `classic:Message` parameter keeps its existing behavior unchanged. A
  payload that can't be converted to the requested type is routed to `onError` instead of being
  silently dropped.
- Added support for Ballerina `transaction` blocks in producers (`transacted: true`), and in consumers and
  `Listener` services (`SESSION_TRANSACTED`).
- Emit the standard `event_*` metrics of the Ballerina observability standard for event integrations.
- Propagate the trace context through the `traceparent`, `tracestate` and `baggage` message properties, so that a
  `Listener` handler span is a child of the span that sent the message.
- Add the standard event-integration tags to producer, consumer, `Caller` and handler spans, and trace the
  commit and rollback of `transaction` blocks.
- Link receive spans to the spans that sent their messages, and settlement spans to the spans that received
  them. An `acknowledge`, `commit`, `rollback`, `recover` or transaction span that settles several messages carries
  `event.batch_size`.
- Added `MessageConsumer.recover()` for `CLIENT_ACKNOWLEDGE` mode. It has the messages the consumer hasn't
  acknowledged redelivered under the redelivery policy, and dead-lettered once their redeliveries run out.
  Before, a pull consumer in this mode had no way to retry a message without closing, and a message that
  always failed was never dead-lettered.

### Changed
- Move to Ballerina Swan Lake Update 14 (2201.14.2) and Java 25.
- Each data binding failure is now printed to standard error, for a `Listener` and a `MessageConsumer`, with the message
  ID, the destination, the reason, and what happens to the message.
- Documented an ActiveMQ limitation: in `AUTO_ACKNOWLEDGE` and `DUPS_OK_ACKNOWLEDGE` modes, the ActiveMQ client
  acknowledges a message before `receive` returns it, so a message is lost if its payload can't be converted or
  processing it fails. Use `SESSION_TRANSACTED` or `CLIENT_ACKNOWLEDGE` mode when messages must not be lost.
- Corrected the documentation of `acknowledge`: it acknowledges every message received so far, not only the given
  message and earlier ones.
- Moved the test-only `TestProducer` native helper out of the released `activemq.classic-native` jar into a
  separate `testOnly`-scoped jar, so test utilities no longer ship in the production artifact.

### Removed
- Removed the unused, auto-generated `gradle/libs.versions.toml` stub.

### Fixed
- Fixed a `Listener` losing its broker connection, and with it every attached service, after an
  unreadable message such as an `ObjectMessage` of an untrusted class ran out of redeliveries. The
  failure handed back to ActiveMQ no longer carries a cause chain the broker can't rebuild.
- Fixed `PrefetchPolicy` being completely non-functional: configuring it at all, even with every
  field set, always crashed with a `NullPointerException` due to 3 of its 4 fields being looked up
  under the wrong native key names.
- Fixed `clientID` silently being a no-op: a case-mismatch in the native lookup key meant an
  explicitly configured `clientID` was always discarded in favor of a random UUID.
- Fixed `ConnectionConfiguration.properties` overriding dedicated fields such as `clientID`. Dedicated
  fields now take precedence. Because `optimizeAcknowledgements` and `setAlwaysSessionAsync` have
  defaults, the `optimizeAcknowledge` and `alwaysSessionAsync` entries are always ignored.
- Fixed a `brokerURL` (or `BrokerURL`) or `java.naming.provider.url` entry in
  `ConnectionConfiguration.properties` replacing the `url` parameter. These entries are now ignored with a
  warning.
- Fixed `exclusive: true` dropping the options a queue or topic name already had, such as
  `orders?consumer.prefetchSize=1`. The exclusive option is now added to the existing ones, replacing an
  exclusive option the name already had.
- Fixed `detach`, `gracefulStop` and `immediateStop` called from a service's own `onMessage` waiting 30 seconds and
  then returning a timeout error: closing the consumer waits for that `onMessage` to return. They now return at
  once, and the consumer, and for a stop the connection, are closed once that `onMessage` returns, so the handler
  can still acknowledge its message after the call.
- Fixed a `detach` while the `Listener` started or stopped ending that start or stop early, so that the other
  services weren't stopped and the connection wasn't closed, and a service attached while the `Listener` started
  never receiving messages.
- Fixed `detach` on a `Listener` the service isn't attached to stopping the service's receiver on its own
  listener. It now returns an error.
- Fixed a `Listener` with `setAlwaysSessionAsync = false` occasionally never delivering a message that arrived while a
  service was being attached or the `Listener` started, and hanging when an `onMessage` attached another service.
- Fixed `detach` of a service attached to several `Listener`s stopping its receiver on another one, and then the
  service being impossible to detach from the rest.
- Fixed `receive` failing for a message type given through a type alias, or a read-only type whose record isn't
  its first member.
- Fixed a `map` payload narrower than `map<classic:Property>`, such as `map<string>`, and a constrained `xml`
  payload, such as `xml<xml:Element>`, accepting a `MapMessage` entry or an XML item of another type. They now
  return a data binding error.
- Fixed data binding errors including the values a record conversion found in the payload, which can be
  sensitive. The first field that failed and its expected type are still named.
- Fixed `SendOptions.scheduledRepeat` being documented as repeating forever at `-1`: ActiveMQ rejects a negative
  value, and the send returns an error. A value outside the `int` range, which wrapped to another value, now
  returns an error too.
- Fixed `PrefetchPolicy` and `RedeliveryPolicy` values above the 32-bit range silently becoming other values, such as
  `4294967296` becoming `0`. Such a count now returns an error, and delays are no longer limited to that range.
- Fixed a service attached to a started `Listener` failing to `detach` itself in the `onMessage` of a message that
  arrived while it was being attached, or the `attach` and the `detach` waiting for each other forever.
- Fixed `gracefulStop` and `immediateStop` called from an `onMessage` that then runs for more than 30 seconds leaving
  the connection open.
- Fixed a consumer that fails to close leaving its session open when a service is detached or its `Listener` stops.
  `detach` now returns the failure.
- Fixed `receive` returning a record that doesn't match a target type that narrows a field other than `payload`, or
  a fixed-length `byte[]` payload such as `byte[4]`. Such a mismatch now returns a data binding error.
- Fixed `receive` panicking for a read-only target type, such as `classic:Message & readonly`. It now returns an
  immutable message.
- Fixed a send to a received message's destination, or with its `replyTo`, ignoring a changed queue or topic name.
- Fixed a `Listener` losing messages while stopping. In `AUTO_ACKNOWLEDGE` and `DUPS_OK_ACKNOWLEDGE`
  modes, messages delivered during `gracefulStop()`, `immediateStop()` or `detach()`, or after `onError`
  panicked, were acknowledged without reaching `onMessage`. They now stay on the broker for queues and
  durable subscriptions.
- Fixed a `Listener` losing messages whose `onMessage` returned an error or panicked. In
  `AUTO_ACKNOWLEDGE` and `DUPS_OK_ACKNOWLEDGE` modes they were acknowledged, and in `CLIENT_ACKNOWLEDGE`
  mode the next `acknowledge()` removed them. They are now redelivered as the `redeliveryPolicy` allows
  and then dead-lettered, as they already were in `SESSION_TRANSACTED` mode, so `onMessage` can run
  more than once for a message. A service on a topic in `DUPS_OK_ACKNOWLEDGE` mode now acknowledges each
  message as in `AUTO_ACKNOWLEDGE`, because ActiveMQ can't redeliver a lazily acknowledged topic message.
- Fixed data binding errors not saying why a payload couldn't be converted. A payload that wasn't valid
  JSON, for example, failed with `Data binding failed: {}`.
