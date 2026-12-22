/*
 * Copyright (c) 2026, WSO2 LLC. (http://www.wso2.com)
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

package io.ballerina.lib.activemq.util;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Test utility that forwards TCP connections to a local broker, so that a test can cut the connection between the
 * connector and the broker without stopping the broker, which the other tests use.
 */
public final class TestBrokerProxy {

    private static final Map<Long, TestBrokerProxy> PROXIES = new ConcurrentHashMap<>();

    private final ServerSocket server;
    private final int brokerPort;
    private final Set<Link> links = ConcurrentHashMap.newKeySet();

    private TestBrokerProxy(int brokerPort) throws IOException {
        this.brokerPort = brokerPort;
        this.server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    }

    /**
     * Starts a proxy on a free port.
     *
     * @param brokerPort the port of the local broker
     * @return the port of the proxy
     * @throws IOException if the proxy can't listen
     */
    public static long startProxy(long brokerPort) throws IOException {
        TestBrokerProxy proxy = new TestBrokerProxy((int) brokerPort);
        long port = proxy.server.getLocalPort();
        PROXIES.put(port, proxy);
        Thread.startVirtualThread(proxy::accept);
        return port;
    }

    /**
     * Cuts the open connections and waits until their clients have noticed. New ones are still
     * accepted, so a failover client can reconnect.
     *
     * @param port the port of the proxy
     * @throws IOException          if a client doesn't notice the cut
     * @throws InterruptedException if interrupted while waiting for a client
     */
    public static void cutConnections(long port) throws IOException, InterruptedException {
        PROXIES.get(port).cut();
    }

    /**
     * Stops accepting connections, then cuts the open ones as {@link #cutConnections} does, so a client
     * can't reconnect.
     *
     * @param port the port of the proxy
     * @throws IOException          if the proxy can't be closed, or a client doesn't notice the cut
     * @throws InterruptedException if interrupted while waiting for a client
     */
    public static void stopProxy(long port) throws IOException, InterruptedException {
        TestBrokerProxy proxy = PROXIES.remove(port);
        if (proxy != null) {
            try {
                proxy.server.close();
                proxy.cut();
            } finally {
                proxy.links.forEach(Link::close);
            }
        }
    }

    private void accept() {
        while (!server.isClosed()) {
            try {
                Link link = connectToBroker(server.accept());
                links.add(link);
                Thread.startVirtualThread(() -> forwardToBroker(link));
                Thread.startVirtualThread(() -> forwardToClient(link));
                if (server.isClosed()) {
                    // Accepted while the proxy was being stopped, which may have missed it.
                    link.close();
                }
            } catch (IOException e) {
                // The proxy was stopped, or the broker refused the connection.
            }
        }
    }

    private Link connectToBroker(Socket client) throws IOException {
        try {
            return new Link(client, new Socket(InetAddress.getLoopbackAddress(), brokerPort));
        } catch (IOException e) {
            closeQuietly(client);
            throw e;
        }
    }

    private static void closeQuietly(Socket socket) {
        try {
            socket.close();
        } catch (IOException e) {
            // Nothing more to do for this socket.
        }
    }

    // Ends once the client has closed its side. After a cut, what the client still sends is dropped.
    private void forwardToBroker(Link link) {
        try (Socket client = link.client(); Socket broker = link.broker()) {
            InputStream fromClient = client.getInputStream();
            byte[] buffer = new byte[8192];
            for (int read = fromClient.read(buffer); read >= 0; read = fromClient.read(buffer)) {
                if (!broker.isClosed()) {
                    write(broker, buffer, read);
                }
            }
        } catch (IOException e) {
            // The client's side was reset, which closes it too.
        } finally {
            links.remove(link);
            link.clientClosed().countDown();
        }
    }

    private static void write(Socket broker, byte[] buffer, int length) {
        try {
            broker.getOutputStream().write(buffer, 0, length);
        } catch (IOException e) {
            // Cut while writing.
        }
    }

    // Once the broker's side is closed, by the broker or a cut, the client sees the end of the stream.
    private void forwardToClient(Link link) {
        try {
            link.broker().getInputStream().transferTo(link.client().getOutputStream());
        } catch (IOException e) {
            // Cut.
        }
        try {
            link.client().shutdownOutput();
        } catch (IOException e) {
            // The client closed first.
        }
    }

    private void cut() throws IOException, InterruptedException {
        List<Link> open = List.copyOf(links);
        for (Link link : open) {
            link.broker().close();
        }
        for (Link link : open) {
            if (!link.clientClosed().await(10, TimeUnit.SECONDS)) {
                throw new IOException("The client didn't notice that its connection was cut");
            }
        }
    }

    // A client's connection and the one the proxy opened to the broker for it.
    private record Link(Socket client, Socket broker, CountDownLatch clientClosed) {

        Link(Socket client, Socket broker) {
            this(client, broker, new CountDownLatch(1));
        }

        void close() {
            closeQuietly(broker);
            closeQuietly(client);
        }
    }
}
