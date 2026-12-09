/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.bundles;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;

/**
 * A local HTTP proxy for HTTPS. It accepts {@code CONNECT host:443}, terminates TLS with the given
 * server context and forwards the decrypted bytes to a local plain HTTP server. It records the
 * {@code CONNECT} targets and the TLS protocols that were negotiated.
 */
final class TlsConnectProxy implements AutoCloseable {

  // The connector reaches the proxy by "127.0.0.1", so every listener and connection in the test
  // uses the IPv4 loopback address, also with -Djava.net.preferIPv6Addresses=true.
  private static final InetAddress LOOPBACK = loopback();

  final Set<String> hosts = ConcurrentHashMap.newKeySet();
  final Set<String> protocols = ConcurrentHashMap.newKeySet();

  private final ServerSocket server;
  private final SSLContext tls;
  private final int target;
  private final List<Socket> sockets = new CopyOnWriteArrayList<>();

  TlsConnectProxy(SSLContext tls, int target) throws IOException {
    this.tls = tls;
    this.target = target;
    server = new ServerSocket(0, 50, LOOPBACK);
    start(this::accept, "gcs-tls-proxy");
  }

  private static InetAddress loopback() {
    try {
      return InetAddress.getByAddress(new byte[] {127, 0, 0, 1});
    } catch (UnknownHostException e) {
      throw new IllegalStateException(e);
    }
  }

  int port() {
    return server.getLocalPort();
  }

  @Override
  public void close() throws IOException {
    server.close();
    sockets.forEach(TlsConnectProxy::closeQuietly);
  }

  private void accept() {
    while (!server.isClosed()) {
      try {
        Socket client = server.accept();
        sockets.add(client);
        start(() -> handle(client), "gcs-tls-proxy-connection");
      } catch (IOException e) {
        return;
      }
    }
  }

  private void handle(Socket client) {
    try {
      String[] requestLine = readHead(client.getInputStream()).split("\r\n", 2)[0].split(" ");
      OutputStream out = client.getOutputStream();
      if (!"CONNECT".equals(requestLine[0])) {
        out.write(
            "HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 0\r\n\r\n"
                .getBytes(StandardCharsets.US_ASCII));
        client.close();
        return;
      }
      hosts.add(requestLine[1]);
      out.write("HTTP/1.1 200 Connection established\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
      out.flush();
      SSLSocket secure =
          (SSLSocket)
              tls.getSocketFactory()
                  .createSocket(client, client.getInetAddress().getHostAddress(), 0, true);
      secure.setUseClientMode(false);
      secure.startHandshake();
      protocols.add(secure.getSession().getProtocol());
      Socket backend = new Socket(LOOPBACK, target);
      sockets.add(secure);
      sockets.add(backend);
      start(() -> pump(secure, backend), "gcs-tls-proxy-upstream");
      pump(backend, secure);
    } catch (IOException e) {
      closeQuietly(client);
    }
  }

  private static String readHead(InputStream in) throws IOException {
    ByteArrayOutputStream head = new ByteArrayOutputStream();
    byte[] end = {'\r', '\n', '\r', '\n'};
    int matched = 0;
    while (matched < end.length) {
      int b = in.read();
      if (b < 0) {
        throw new IOException("Connection closed before the request head ended");
      }
      head.write(b);
      matched = b == end[matched] ? matched + 1 : (b == '\r' ? 1 : 0);
    }
    return new String(head.toByteArray(), StandardCharsets.US_ASCII);
  }

  private static void pump(Socket from, Socket to) {
    try {
      InputStream in = from.getInputStream();
      OutputStream out = to.getOutputStream();
      byte[] buffer = new byte[8192];
      for (int n = in.read(buffer); n >= 0; n = in.read(buffer)) {
        out.write(buffer, 0, n);
        out.flush();
      }
    } catch (IOException e) {
      // One side closed the connection.
    } finally {
      closeQuietly(from);
      closeQuietly(to);
    }
  }

  private static void start(Runnable runnable, String name) {
    Thread thread = new Thread(runnable, name);
    thread.setDaemon(true);
    thread.start();
  }

  private static void closeQuietly(Socket socket) {
    try {
      socket.close();
    } catch (IOException e) {
      // Ignore.
    }
  }
}
