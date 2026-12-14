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
import jakarta.jms.IllegalStateException;
import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.MessageListener;
import jakarta.jms.Session;
import org.apache.activemq.ActiveMQSession;

import java.io.PrintStream;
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
    // The thread closing the consumer and session, once a stop has started it.
    private volatile Thread closer;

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
        if (closed.get()) {
            return;
        }
        this.consumer.setMessageListener(this);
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
     * deadlock in some providers. Closing the consumer waits for a message in progress to complete. Called from the
     * delivery of one of this receiver's messages, such as a detach in onMessage, it doesn't wait for the close: the
     * close waits for that delivery, so it completes once the delivery returns.
     *
     * @return true if the close completes after this call returns, because it was called from this receiver's own
     *         delivery; the connection must then stay open until {@link #awaitClosed()} returns
     * @throws Exception if an error occurs during shutdown
     */
    public boolean stop() throws Exception {
        boolean fromDelivery = DELIVERING.get() == this;
        if (!closed.compareAndSet(false, true)) {
            // Already stopping, perhaps by a detach earlier in this same delivery.
            Thread closing = this.closer;
            return fromDelivery && closing != null && closing.isAlive();
        }
        try {
            this.consumer.setMessageListener(null);
        } catch (IllegalStateException e) {
            // The consumer is already closed, for example because its connection was closed, so nothing
            // more can be delivered to the service.
        } catch (JMSException e) {
            // Closing the consumer below still stops delivery, so this is only reported.
            ERR_OUT.println("Failed to clear the message listener while stopping: " + e.getMessage());
        }
        Thread closing = new Thread(() -> {
            try {
                this.consumer.close();
                this.session.close();
            } catch (JMSException e) {
                this.messageDispatcher.onError(e);
            } catch (RuntimeException e) {
                // A connection closed meanwhile has already closed the consumer and session, and ActiveMQ can fail
                // on closing them again.
                if (!isConnectionClosed()) {
                    this.messageDispatcher.onError(e);
                }
            } finally {
                // Stopping hands back what the session hadn't settled, even if a close failed.
                ActiveMQSettlementUtil.releaseUnsettled(this.session);
            }
        }, "activemq-listener-closer");
        this.closer = closing;
        closing.start();
        if (fromDelivery) {
            // Waiting here would wait on this delivery's own return until the timeout.
            return true;
        }
        awaitClosed();
        return false;
    }

    /**
     * Waits, for up to 30 seconds, for the close that {@link #stop()} started.
     *
     * @throws JMSException if the close is still running after that
     */
    void awaitClosed() throws JMSException {
        Thread closing = this.closer;
        if (closing == null) {
            return;
        }
        try {
            closing.join(STOP_TIMEOUT_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }
        if (closing.isAlive()) {
            throw new JMSException("Timed out while closing the ActiveMQ consumer and session");
        }
    }
}
