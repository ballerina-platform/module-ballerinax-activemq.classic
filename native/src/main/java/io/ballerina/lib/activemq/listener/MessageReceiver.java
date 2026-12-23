/*
 * Copyright (c) 2025, WSO2 LLC. (http://www.wso2.com)
 *
 * WSO2 LLC. licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.ballerina.lib.activemq.listener;

import io.ballerina.lib.activemq.observability.ActiveMQSettlementUtil;
import jakarta.jms.Connection;
import jakarta.jms.IllegalStateException;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageListener;
import jakarta.jms.Session;
import org.apache.activemq.ActiveMQSession;

import java.io.PrintStream;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A message receiver that registers as a native JMS {@code MessageListener} and dispatches
 * delivered messages to the Ballerina service using the message dispatcher. {@code onMessage}
 * dispatches synchronously, so a single JMS session's inherent serial-delivery guarantee keeps
 * messages for this service processed one at a time.
 *
 * @since 0.1.0
 */
public class MessageReceiver implements MessageListener {
    private static final long STOP_TIMEOUT_MS = 30000;
    private static final PrintStream ERR_OUT = System.err;
    // The receiver whose message the current thread is delivering, if any.
    private static final ThreadLocal<MessageReceiver> DELIVERING = new ThreadLocal<>();

    private final AtomicBoolean closed = new AtomicBoolean(false);
    // Counted down once the consumer and session are closed.
    private final CountDownLatch closedSignal = new CountDownLatch(1);
    // Why the consumer or session couldn't be closed, if so. Set before closedSignal is counted down.
    private volatile JMSException closeFailure;
    // Set by a stop called from this receiver's own delivery: the close starts once that delivery returns.
    private volatile boolean closeAfterDelivery = false;
    // Guards registering and clearing this receiver as the consumer's listener. It isn't held while ActiveMQ registers
    // the listener: that waits for a delivery in progress, and a stop called from that delivery needs the lock.
    private final Object listenerLock = new Object();
    // Whether ActiveMQ is registering this receiver, and whether a stop left clearing it until that ends.
    private boolean registering = false;
    private boolean clearOnceRegistered = false;

    private final Session session;
    private final MessageConsumer consumer;
    private final MessageDispatcher messageDispatcher;

    /**
     * Creates a new message receiver.
     *
     * @param session            the JMS session
     * @param consumer           the JMS message consumer
     * @param messageDispatcher  the dispatcher for delivering messages to Ballerina service
     */
    public MessageReceiver(Session session, MessageConsumer consumer, MessageDispatcher messageDispatcher) {
        this.session = session;
        this.consumer = consumer;
        this.messageDispatcher = messageDispatcher;
    }

    /**
     * Invoked by the JMS provider when a message is delivered. Dispatches the message to the
     * Ballerina service synchronously on this delivery thread.
     * <p>
     * Every delivered message is dispatched, even one that arrives while {@link #stop()} is running.
     * Returning without dispatching would make the provider treat the message as consumed, so in
     * {@code AUTO_ACKNOWLEDGE} and {@code DUPS_OK_ACKNOWLEDGE} it would be acknowledged and lost.
     * {@link #stop()} prevents new deliveries by clearing this listener instead.
     *
     * @param message  the JMS message delivered by the provider
     */
    @Override
    public void onMessage(Message message) {
        whileDelivering(() -> this.messageDispatcher.onMessage(message));
    }

    private boolean isConnectionClosed() {
        return this.session instanceof ActiveMQSession activeMQSession
                && (activeMQSession.getConnection().isClosed() || activeMQSession.getConnection().isClosing());
    }

    // Runs a delivery, so that stop() can tell when it is called from it.
    void whileDelivering(Runnable delivery) {
        MessageReceiver previous = DELIVERING.get();
        DELIVERING.set(this);
        try {
            delivery.run();
        } finally {
            if (previous == null) {
                DELIVERING.remove();
            } else {
                DELIVERING.set(previous);
            }
            // A stop called from this delivery left the close until now, after the handler settled its message.
            if (closeAfterDelivery) {
                closeAfterDelivery = false;
                startClose();
            }
        }
    }

    /**
     * Starts consuming messages by registering this receiver as the consumer's native JMS
     * message listener.
     *
     * @throws JMSException if registering the listener fails
     */
    public void consume() throws JMSException {
        // A receiver stopped meanwhile, such as by a detach while the listener starts, stays stopped.
        synchronized (listenerLock) {
            if (closed.get()) {
                return;
            }
            registering = true;
        }
        try {
            this.consumer.setMessageListener(this);
        } finally {
            synchronized (listenerLock) {
                registering = false;
                if (clearOnceRegistered) {
                    stopDeliveries();
                }
                listenerLock.notifyAll();
            }
        }
    }

    private void stopDeliveries() {
        try {
            this.consumer.setMessageListener(null);
        } catch (IllegalStateException e) {
            // The consumer is already closed, for example because its connection was closed, so nothing
            // more can be delivered to the service.
        } catch (JMSException e) {
            // Closing the consumer still stops delivery, so this is only reported.
            ERR_OUT.println("Failed to clear the message listener while stopping: " + e.getMessage());
        }
    }

    private void awaitRegistered() {
        boolean interrupted = false;
        synchronized (listenerLock) {
            while (registering) {
                try {
                    listenerLock.wait();
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * The receiver whose message the current thread is delivering, if any.
     *
     * @return the receiver, or null outside a delivery
     */
    static MessageReceiver currentDelivery() {
        return DELIVERING.get();
    }

    /**
     * Whether this receiver's session belongs to the given connection.
     *
     * @param connection the connection
     * @return true if the session is one of that connection's
     */
    boolean usesConnection(Connection connection) {
        return this.session instanceof ActiveMQSession activeMQSession && activeMQSession.getConnection() == connection;
    }

    /**
     * Stops the message receiver.
     * <p>
     * First clears this receiver as the consumer's message listener, so the service is given no new
     * messages. A message the provider has already handed to {@link #onMessage} still completes.
     * Messages that arrive after the listener is cleared stay unacknowledged in the consumer's buffer.
     * For a queue or durable subscription, closing the consumer returns them to the broker for
     * redelivery; a non-durable topic subscription ends with the consumer, so they aren't kept.
     * <p>
     * Then closes the JMS consumer and session on a dedicated thread, bounded by a 30-second timeout,
     * since closing them from the JMS delivery thread itself (e.g. from within {@code onMessage}) can
     * deadlock in some providers. ActiveMQ's consumer close drops the messages the session has delivered before it
     * waits for a delivery in progress. So when called from the delivery of one of this receiver's messages, such as a
     * detach in onMessage, the close starts only once that delivery returns, after the handler has settled its
     * message, and this doesn't wait for it.
     *
     * @return true if the close completes after this call returns, because it was called from this receiver's own
     *         delivery; the connection must then stay open until {@link #awaitDeferredClose()} returns
     * @throws Exception if the close fails or takes longer than the timeout
     */
    public boolean stop() throws Exception {
        boolean fromDelivery = DELIVERING.get() == this;
        synchronized (listenerLock) {
            if (!closed.compareAndSet(false, true)) {
                // Already stopping, perhaps by a detach earlier in this same delivery.
                return fromDelivery && closedSignal.getCount() > 0;
            }
            // ActiveMQ delivers only once it has set the listener, so a delivery can clear it at once. Any other stop
            // could clear it just before ActiveMQ sets it.
            if (registering && !fromDelivery) {
                clearOnceRegistered = true;
            } else {
                stopDeliveries();
            }
        }
        if (fromDelivery) {
            // ActiveMQ's consumer close drops the messages the session has delivered before it waits for a delivery
            // in progress, so closing now would drop this one before the handler settles it. The close starts once
            // this delivery returns.
            closeAfterDelivery = true;
            return true;
        }
        startClose();
        awaitClosed();
        if (closeFailure != null) {
            throw closeFailure;
        }
        return false;
    }

    private void startClose() {
        Thread closing = new Thread(() -> {
            try {
                awaitRegistered();
                // Each on its own, so that a consumer that fails to close doesn't leave the session open.
                close(this.consumer::close);
                close(this.session::close);
            } finally {
                // Stopping hands back what the session hadn't settled, even if a close failed.
                ActiveMQSettlementUtil.releaseUnsettled(this.session);
                closedSignal.countDown();
            }
        }, "activemq-listener-closer");
        closing.start();
    }

    private void close(ResourceClose resource) {
        try {
            resource.close();
        } catch (JMSException | RuntimeException e) {
            // A connection closed meanwhile has already closed the consumer and session, and ActiveMQ can fail on
            // closing them again.
            boolean connectionClosed = isConnectionClosed();
            if (!connectionClosed) {
                recordCloseFailure(e);
            }
            if (!connectionClosed || e instanceof JMSException) {
                reportCloseFailure(e);
            }
        }
    }

    // Overridden in tests, which have no service to dispatch to.
    void reportCloseFailure(Exception e) {
        this.messageDispatcher.onError(e);
    }

    private void recordCloseFailure(Exception e) {
        if (closeFailure != null) {
            closeFailure.addSuppressed(e);
            return;
        }
        JMSException failure = new JMSException("Failed to close the ActiveMQ consumer and session: "
                + e.getMessage());
        failure.initCause(e);
        closeFailure = failure;
    }

    @FunctionalInterface
    private interface ResourceClose {
        void close() throws JMSException;
    }

    /**
     * Whether the close has ended, even if it failed.
     *
     * @return false while the close hasn't started or is still running
     */
    boolean isCloseCompleted() {
        return closedSignal.getCount() == 0;
    }

    /**
     * Waits, without a limit, for the close that a {@link #stop()} called from this receiver's own delivery left for
     * later. It starts only once the handler returns, however long that takes.
     *
     * @throws InterruptedException if the thread is interrupted while waiting
     */
    void awaitDeferredClose() throws InterruptedException {
        closedSignal.await();
    }

    /**
     * Waits, for up to 30 seconds, for the close that {@link #stop()} started.
     *
     * @throws JMSException if the close is still running after that
     */
    private void awaitClosed() throws JMSException {
        if (!closed.get()) {
            return;
        }
        try {
            if (!closedSignal.await(STOP_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                throw new JMSException("Timed out while closing the ActiveMQ consumer and session");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
