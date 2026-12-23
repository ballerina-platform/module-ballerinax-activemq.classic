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

import io.ballerina.lib.activemq.LoggingExceptionListener;
import io.ballerina.lib.activemq.observability.ActiveMQConnectionObserver;
import io.ballerina.lib.activemq.observability.ActiveMQObservabilityConstants;
import io.ballerina.lib.activemq.util.ConnectionConfig;
import io.ballerina.lib.activemq.util.ConnectionFactoryUtils;
import io.ballerina.runtime.api.Environment;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BObject;
import io.ballerina.runtime.api.values.BString;
import jakarta.jms.Connection;
import jakarta.jms.JMSException;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Queue;
import jakarta.jms.Session;
import jakarta.jms.Topic;
import org.apache.activemq.ActiveMQConnectionFactory;
import org.apache.activemq.ActiveMQMessageConsumer;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static io.ballerina.lib.activemq.util.ActiveMQConstants.ACTIVEMQ_ERROR;
import static io.ballerina.lib.activemq.util.ActiveMQConstants.EXCLUSIVE_CONSUMER_OPTION;
import static io.ballerina.lib.activemq.util.CommonUtils.createError;
import static io.ballerina.lib.activemq.util.CommonUtils.getAcknowledgementMode;

/**
 * Native implementation of the Ballerina ActiveMQ Listener. This class manages JMS connections,
 * service attachments, and message consumer lifecycle.
 *
 * @since 0.1.0
 */
public final class Listener {
    static final String NATIVE_CONNECTION = "native.connection";
    static final String NATIVE_SERVICE_LIST = "native.service.list";
    private static final PrintStream ERR_OUT = System.err;
    static final String NATIVE_SERVICE = "native.service";
    static final String NATIVE_RECEIVER = "native.receiver";
    static final String LISTENER_STARTED = "listener.started";
    static final String DURABLE = "DURABLE";

    // Guards which attachment a service object is registered with: each listener has its own service list lock, and one
    // service can be attached to several listeners.
    private static final Object REGISTRATION_LOCK = new Object();

    private Listener() {
    }

    /**
     * Initializes the ActiveMQ listener by creating a JMS connection factory and connection.
     *
     * @param bListener       the Ballerina listener object
     * @param url             the broker URL
     * @param configurations  the connection configurations
     * @return null on success, BError on failure
     */
    public static Object init(BObject bListener, BString url, BMap<BString, Object> configurations) {
        Connection connection = null;
        try {
            ConnectionConfig config = new ConnectionConfig(configurations);
            ActiveMQConnectionFactory factory = ConnectionFactoryUtils.createConnectionFactory(
                    url.getValue(), config);

            connection = factory.createConnection();
            ActiveMQConnectionObserver.connectionCreated(connection, ActiveMQObservabilityConstants.TYPE_LISTENER);
            connection.setExceptionListener(new LoggingExceptionListener());
            bListener.addNativeData(NATIVE_CONNECTION, connection);
            // Synchronized: services can be attached, detached and stopped from different strands.
            bListener.addNativeData(NATIVE_SERVICE_LIST, Collections.synchronizedList(new ArrayList<BObject>()));
        } catch (Exception e) {
            if (connection != null) {
                try {
                    connection.close();
                } catch (JMSException closeError) {
                    e.addSuppressed(closeError);
                }
            }
            return createError(ACTIVEMQ_ERROR, String.format("Failed to initialize listener: %s", e.getMessage()), e);
        }
        return null;
    }

    /**
     * Attaches a Ballerina service to the listener. Creates a JMS session and consumer for the
     * service based on its configuration.
     *
     * @param env        the Ballerina runtime environment
     * @param bListener  the Ballerina listener object
     * @param bService   the Ballerina service to attach
     * @param name       reserved for future use (currently unused)
     * @return null on success, BError on failure
     */
    public static Object attach(Environment env, BObject bListener, BObject bService, Object name) {
        Connection connection = (Connection) bListener.getNativeData(NATIVE_CONNECTION);
        Session session = null;
        MessageConsumer consumer = null;
        AtomicBoolean cleanupPerformed = new AtomicBoolean();
        try {
            Service.validateService(bService);
            Service nativeService = new Service(bService);
            ServiceConfig svcConfig = nativeService.getServiceConfig();

            if ((svcConfig instanceof QueueConfig queueConfig && queueConfig.queueName().isEmpty())
                    || (svcConfig instanceof TopicConfig topicConfig && topicConfig.topicName().isEmpty())) {
                throw new IllegalArgumentException("Invalid destination name: a non-empty name is required");
            }

            int sessionAckMode = getAcknowledgementMode(svcConfig.ackMode());
            // ActiveMQ doesn't keep the messages a topic consumer has received in DUPS_OK_ACKNOWLEDGE mode, so it
            // can't redeliver one that onMessage fails on, and the message is lost. Such a session acknowledges each
            // message instead, as in AUTO_ACKNOWLEDGE, so that a failed one is redelivered and dead-lettered.
            if (sessionAckMode == Session.DUPS_OK_ACKNOWLEDGE && svcConfig instanceof TopicConfig) {
                sessionAckMode = Session.AUTO_ACKNOWLEDGE;
            }
            session = connection.createSession(sessionAckMode);
            consumer = getConsumer(session, svcConfig);

            MessageDispatcher messageDispatcher = new MessageDispatcher(env.getRuntime(), nativeService, connection,
                    session, consumer, sessionAckMode == Session.SESSION_TRANSACTED);
            MessageReceiver receiver = new MessageReceiver(session, consumer, messageDispatcher);
            messageDispatcher.setReceiver(receiver);
            List<BObject> services = getBServices(bListener);
            Registration registration = new Registration(bService, nativeService, receiver);
            completeAttachment(receiver, consumer, session, () -> {
                // Under the list's lock, so that start() either has this service in its copy or this sees it started.
                synchronized (services) {
                    registration.publish();
                    services.add(bService);
                    return Boolean.TRUE.equals(bListener.getNativeData(LISTENER_STARTED));
                }
            }, () -> {
                services.remove(bService);
                registration.undo();
            }, () -> cleanupPerformed.set(true));
        } catch (JMSException | RuntimeException e) {
            if (!cleanupPerformed.get()) {
                closeAttachResources(consumer, session, e);
            }
            String errorMsg = Objects.isNull(e.getMessage()) ? "Unknown error" : e.getMessage();
            return createError(ACTIVEMQ_ERROR, String.format("Failed to attach service to listener: %s", errorMsg), e);
        }
        return null;
    }

    /** Registers a service object with one attachment, and puts back its earlier registration if that one fails. */
    static final class Registration {
        private final BObject bService;
        private final Object nativeService;
        private final Object receiver;
        private Object previousService;
        private Object previousReceiver;

        Registration(BObject bService, Object nativeService, Object receiver) {
            this.bService = bService;
            this.nativeService = nativeService;
            this.receiver = receiver;
        }

        void publish() {
            synchronized (REGISTRATION_LOCK) {
                previousService = bService.getNativeData(NATIVE_SERVICE);
                previousReceiver = bService.getNativeData(NATIVE_RECEIVER);
                bService.addNativeData(NATIVE_SERVICE, nativeService);
                bService.addNativeData(NATIVE_RECEIVER, receiver);
            }
        }

        void undo() {
            synchronized (REGISTRATION_LOCK) {
                // Another listener may have attached the service since: its registration stays.
                if (bService.getNativeData(NATIVE_RECEIVER) == receiver) {
                    bService.addNativeData(NATIVE_SERVICE, previousService);
                    bService.addNativeData(NATIVE_RECEIVER, previousReceiver);
                }
            }
        }
    }

    static void completeAttachment(MessageReceiver receiver, MessageConsumer consumer, Session session,
                                   BooleanSupplier publish, Runnable unpublish) throws JMSException {
        completeAttachment(receiver, consumer, session, publish, unpublish, () -> {
        });
    }

    // publish says whether the listener has started, so that the service must start consuming.
    private static void completeAttachment(MessageReceiver receiver, MessageConsumer consumer, Session session,
                                           BooleanSupplier publish, Runnable unpublish, Runnable cleanupMarker)
            throws JMSException {
        try {
            // Published first: consuming can deliver a message at once, and its onMessage may detach the service. For
            // the same reason no lock is held while consuming starts: it waits for a delivery in progress, whose
            // detach would wait for the lock.
            if (publish.getAsBoolean()) {
                receiver.consume();
            }
        } catch (JMSException | RuntimeException e) {
            unpublish.run();
            closeAttachResources(consumer, session, e);
            cleanupMarker.run();
            throw e;
        }
    }

    private static void closeAttachResources(MessageConsumer consumer, Session session, Throwable cause) {
        if (consumer != null) {
            try {
                consumer.close();
            } catch (JMSException e) {
                cause.addSuppressed(e);
            }
        }
        if (session != null) {
            try {
                session.close();
            } catch (JMSException e) {
                cause.addSuppressed(e);
            }
        }
    }

    /**
     * Detaches a Ballerina service from the listener by stopping its message receiver and
     * removing it from the listener's bookkeeping. The service gets no new messages, a message in
     * progress completes, and undelivered messages are returned to the broker for a queue or durable
     * subscription (a non-durable topic subscription ends, so they aren't kept).
     *
     * @param bListener  the Ballerina listener
     * @param bService   the Ballerina service to detach
     * @return null on success, BError on failure
     */
    public static Object detach(BObject bListener, BObject bService) {
        Object receiver = bService.getNativeData(NATIVE_RECEIVER);
        try {
            if (Objects.isNull(receiver)) {
                return createError(ACTIVEMQ_ERROR, "Could not find the native ActiveMQ message receiver");
            }
            // The receiver belongs to the listener the service is attached to, which may be another one.
            if (!getBServices(bListener).contains(bService)) {
                return createError(ACTIVEMQ_ERROR, "Failed to detach a service from the listener: the service "
                        + "isn't attached to this listener");
            }
            ((MessageReceiver) receiver).stop();
        } catch (Exception e) {
            String errorMsg = Objects.isNull(e.getMessage()) ? "Unknown error" : e.getMessage();
            return createError(ACTIVEMQ_ERROR,
                    String.format("Failed to detach a service from the listener: %s", errorMsg), e);
        }
        getBServices(bListener).remove(bService);
        bService.addNativeData(NATIVE_SERVICE, null);
        bService.addNativeData(NATIVE_RECEIVER, null);
        return null;
    }

    /**
     * Starts the ActiveMQ listener by starting the JMS connection and initiating message
     * consumption for all attached services.
     *
     * @param bListener  the Ballerina listener object
     * @return null on success, BError on failure
     */
    public static Object start(BObject bListener) {
        Connection connection = (Connection) bListener.getNativeData(NATIVE_CONNECTION);
        try {
            connection.start();
            ActiveMQConnectionObserver.connectionStarted(connection, ActiveMQObservabilityConstants.TYPE_LISTENER);
            List<MessageReceiver> receivers;
            List<BObject> services = getBServices(bListener);
            synchronized (services) {
                // Marked started together with the copy, so that an attach either is in the copy or sees the listener
                // started and consumes by itself.
                bListener.addNativeData(LISTENER_STARTED, Boolean.TRUE);
                receivers = receiversOf(services);
            }
            for (MessageReceiver receiver : receivers) {
                receiver.consume();
            }
        } catch (JMSException e) {
            String errorMsg = Objects.isNull(e.getMessage()) ? "Unknown error" : e.getMessage();
            return createError(ACTIVEMQ_ERROR,
                    String.format("Error occurred while starting the Ballerina ActiveMQ listener: %s", errorMsg), e);
        }
        return null;
    }

    /**
     * Gracefully stops the ActiveMQ listener. Stops all message receivers first, then stops and
     * closes the JMS connection. Services get no new messages, messages in progress complete, and
     * undelivered messages are returned to the broker for queues and durable subscriptions
     * (non-durable topic subscriptions end, so they aren't kept). Called from a service's
     * {@code onMessage}, it returns at once, and the connection is stopped and closed once that
     * {@code onMessage} has returned.
     *
     * @param bListener  the Ballerina listener object
     * @return null on success, BError on failure
     */
    public static Object gracefulStop(BObject bListener) {
        return stopListener(bListener, "gracefully stopping");
    }

    /**
     * Immediately stops the ActiveMQ listener. Stops all message receivers, then stops and closes
     * the JMS connection. This currently behaves the same as {@link #gracefulStop(BObject)}: messages
     * in progress complete, and undelivered messages are returned to the broker for queues and durable
     * subscriptions (non-durable topic subscriptions end, so they aren't kept).
     *
     * @param bListener  the Ballerina listener object
     * @return null on success, BError on failure
     */
    public static Object immediateStop(BObject bListener) {
        return stopListener(bListener, "immediately stopping");
    }

    // Stops every receiver, then stops and closes the connection. A receiver stopped from its own delivery closes
    // only once that delivery returns, and closing the connection before it would race with that close, so the
    // connection is then closed in the background after it.
    private static Object stopListener(BObject bListener, String action) {
        Connection nativeConnection = (Connection) bListener.getNativeData(NATIVE_CONNECTION);
        List<MessageReceiver> closingLater = new ArrayList<>();
        boolean closesNow = true;
        try {
            List<BObject> services = getBServices(bListener);
            List<MessageReceiver> receivers;
            synchronized (services) {
                receivers = receiversOf(services);
            }
            for (MessageReceiver receiver : receivers) {
                try {
                    if (receiver.stop()) {
                        closingLater.add(receiver);
                    }
                } catch (JMSException e) {
                    // A close that failed was reported to onError, and closing the connection below closes what it
                    // left open. One that is still running keeps the connection open for the message in progress.
                    if (!receiver.isCloseCompleted()) {
                        throw e;
                    }
                }
            }
            // A service that detached itself earlier in this delivery is no longer in the list, but its close still
            // waits for the delivery, so the connection must stay open until then too.
            MessageReceiver delivering = MessageReceiver.currentDelivery();
            if (delivering != null && delivering.usesConnection(nativeConnection)
                    && !closingLater.contains(delivering) && delivering.stop()) {
                closingLater.add(delivering);
            }
            if (!closingLater.isEmpty()) {
                closesNow = false;
                closeAfter(closingLater, nativeConnection, action);
                return null;
            }
            nativeConnection.stop();
            nativeConnection.close();
        } catch (Exception e) {
            String errorMsg = Objects.isNull(e.getMessage()) ? "Unknown error" : e.getMessage();
            return createError(ACTIVEMQ_ERROR,
                    String.format("Error occurred while %s the Ballerina ActiveMQ listener: %s", action, errorMsg), e);
        } finally {
            if (closesNow) {
                ActiveMQConnectionObserver.connectionClosed(nativeConnection);
            }
        }
        return null;
    }

    // Stops and closes the connection once the receivers have closed, however long their handlers take: giving up would
    // leave the connection open for good. Nothing waits for it, so a failure is printed.
    private static void closeAfter(List<MessageReceiver> receivers, Connection connection, String action) {
        Thread stopping = new Thread(() -> {
            try {
                for (MessageReceiver receiver : receivers) {
                    receiver.awaitDeferredClose();
                }
                connection.stop();
                connection.close();
            } catch (Exception e) {
                ERR_OUT.println(String.format("Error occurred while %s the Ballerina ActiveMQ listener: %s", action,
                        e.getMessage()));
            } finally {
                ActiveMQConnectionObserver.connectionClosed(connection);
            }
        }, "activemq-listener-stopper");
        stopping.start();
    }

    /**
     * Creates a JMS message consumer based on the service configuration (queue or topic).
     *
     * @param session    the JMS session
     * @param svcConfig  the service configuration
     * @return the configured message consumer
     * @throws JMSException if consumer creation fails
     */
    private static MessageConsumer getConsumer(Session session, ServiceConfig svcConfig)
            throws JMSException {
        MessageConsumer baseConsumer;
        if (svcConfig instanceof QueueConfig queueConfig) {
            String queueName = queueConfig.queueName();
            if (queueConfig.exclusive()) {
                queueName = withDestinationOption(queueName, EXCLUSIVE_CONSUMER_OPTION);
            }
            Queue queue = session.createQueue(queueName);
            baseConsumer = session.createConsumer(queue, queueConfig.messageSelector());
        } else {
            TopicConfig topicConfig = (TopicConfig) svcConfig;
            String topicName = topicConfig.topicName();
            if (topicConfig.exclusive()) {
                topicName = withDestinationOption(topicName, EXCLUSIVE_CONSUMER_OPTION);
            }
            Topic topic = session.createTopic(topicName);
            if (topicConfig.consumerType().equals(DURABLE)) {
                baseConsumer = session.createDurableSubscriber(
                        topic, topicConfig.subscriberName(), topicConfig.messageSelector(), topicConfig.noLocal());
            } else {
                baseConsumer = session.createConsumer(topic, topicConfig.messageSelector(), topicConfig.noLocal());
            }
        }
        ActiveMQMessageConsumer consumer = (ActiveMQMessageConsumer) baseConsumer;
        if (svcConfig.redeliveryPolicyConfig() != null) {
            consumer.setRedeliveryPolicy(ConnectionFactoryUtils.buildRedeliveryPolicy(
                    svcConfig.redeliveryPolicyConfig()));
        }
        return consumer;
    }

    // The receivers of the attached services, read while the caller holds the list's lock. The receivers are copied,
    // not the services: a service detached and attached to another listener after this gets a new receiver, which
    // this listener must not start or stop.
    private static List<MessageReceiver> receiversOf(List<BObject> services) {
        List<MessageReceiver> receivers = new ArrayList<>();
        for (BObject service : services) {
            if (service.getNativeData(NATIVE_RECEIVER) instanceof MessageReceiver receiver) {
                receivers.add(receiver);
            }
        }
        return receivers;
    }

    /**
     * Adds an option to a destination name, after any options the name already has, such as
     * {@code orders?consumer.prefetchSize=1}. An existing option that ActiveMQ would apply through the same setter,
     * such as {@code consumer.exclusive=false} or {@code consumer.Exclusive=false}, is removed, so that the added one
     * is the only one; the other options are kept as they are.
     *
     * @param name    the destination name, with or without options
     * @param option  the option to add, such as {@code consumer.exclusive=true}
     * @return the destination name with the option added
     */
    static String withDestinationOption(String name, String option) {
        int query = name.indexOf('?');
        if (query < 0) {
            return name + "?" + option;
        }
        String optionName = optionName(option);
        StringBuilder result = new StringBuilder(name.substring(0, query + 1));
        for (String existing : name.substring(query + 1).split("&")) {
            if (!existing.isEmpty() && !sameOption(optionName(existing), optionName)) {
                result.append(existing).append('&');
            }
        }
        return result.append(option).toString();
    }

    private static String optionName(String option) {
        int equals = option.indexOf('=');
        return equals < 0 ? option : option.substring(0, equals);
    }

    // ActiveMQ applies a consumer.* option through the setter named after the rest of the name, whose first letter's
    // case doesn't matter: consumer.Exclusive sets the same property as consumer.exclusive.
    private static boolean sameOption(String first, String second) {
        int prefix = first.indexOf('.') + 1;
        return first.length() == second.length() && first.length() > prefix
                && first.regionMatches(0, second, 0, prefix)
                && Character.toUpperCase(first.charAt(prefix)) == Character.toUpperCase(second.charAt(prefix))
                && first.regionMatches(prefix + 1, second, prefix + 1, first.length() - prefix - 1);
    }

    /**
     * Retrieves the list of attached Ballerina services from the listener's native data.
     *
     * @param bListener  the Ballerina listener object
     * @return list of attached Ballerina service objects
     * @throws IllegalStateException if the native data is not a List<BObject>
     */
    @SuppressWarnings("unchecked")
    private static List<BObject> getBServices(BObject bListener) {
        Object nativeData = bListener.getNativeData(NATIVE_SERVICE_LIST);
        if (nativeData instanceof List<?>) {
            return (List<BObject>) nativeData;
        } else {
            throw new IllegalStateException("Expected List<BObject> but got: " +
                    (nativeData != null ? nativeData.getClass() : "null"));
        }
    }
}
