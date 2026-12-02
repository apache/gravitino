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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UnsupportedEncodingException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A minimal in-memory GCS JSON API and OAuth token endpoint over plain HTTP. It implements what the
 * GCS connector uses to create, stat, read and list a file: object metadata, listing, resumable
 * uploads, media downloads and batch requests.
 */
final class FakeGcsServer implements AutoCloseable {

  static final String BUCKET = "test-bucket";
  static final String TOKEN = "fake-access-token";

  // The connector reaches the proxy by "127.0.0.1", so every listener and connection in the test
  // uses the IPv4 loopback address, also with -Djava.net.preferIPv6Addresses=true.
  private static final InetAddress LOOPBACK = loopback();

  final Map<String, byte[]> objects = new ConcurrentHashMap<>();
  final AtomicInteger tokenRequests = new AtomicInteger();
  final AtomicInteger batchRequests = new AtomicInteger();
  final List<String> storageRequests = new CopyOnWriteArrayList<>();
  final List<String> authorizations = new CopyOnWriteArrayList<>();
  final List<String> unexpected = new CopyOnWriteArrayList<>();
  volatile String tokenRequestBody = "";

  private final HttpServer server;
  private final Map<String, ByteArrayOutputStream> uploads = new ConcurrentHashMap<>();
  private final Map<String, String> uploadNames = new ConcurrentHashMap<>();
  private final AtomicInteger uploadIds = new AtomicInteger();

  FakeGcsServer() throws IOException {
    server = HttpServer.create(new InetSocketAddress(LOOPBACK, 0), 0);
    server.createContext("/", this::handle);
    server.start();
  }

  private static InetAddress loopback() {
    try {
      return InetAddress.getByAddress(new byte[] {127, 0, 0, 1});
    } catch (UnknownHostException e) {
      throw new IllegalStateException(e);
    }
  }

  int port() {
    return server.getAddress().getPort();
  }

  @Override
  public void close() {
    server.stop(0);
  }

  private void handle(HttpExchange exchange) throws IOException {
    try {
      Map<String, String> headers = new HashMap<>();
      exchange
          .getRequestHeaders()
          .forEach((k, v) -> headers.put(k.toLowerCase(Locale.ROOT), v.get(0)));
      Response response =
          dispatch(
              exchange.getRequestMethod(),
              exchange.getRequestURI(),
              headers,
              readAll(exchange.getRequestBody()));
      response.headers.forEach((k, v) -> exchange.getResponseHeaders().add(k, v));
      exchange.sendResponseHeaders(
          response.status, response.body.length == 0 ? -1 : response.body.length);
      if (response.body.length > 0) {
        try (OutputStream out = exchange.getResponseBody()) {
          out.write(response.body);
        }
      }
    } finally {
      exchange.close();
    }
  }

  private Response dispatch(String method, URI uri, Map<String, String> headers, byte[] body)
      throws IOException {
    String path = uri.getRawPath();
    Map<String, String> query = query(uri.getRawQuery());
    if ("POST".equals(method) && "/token".equals(path)) {
      tokenRequests.incrementAndGet();
      tokenRequestBody = new String(body, StandardCharsets.UTF_8);
      return json(
          200,
          "{\"access_token\":\"" + TOKEN + "\",\"token_type\":\"Bearer\",\"expires_in\":3600}");
    }
    storageRequests.add(method + " " + uri);
    authorizations.add(String.valueOf(headers.get("authorization")));

    String objectsPath = "/storage/v1/b/" + BUCKET + "/o";
    String downloadPath = "/download/storage/v1/b/" + BUCKET + "/o/";
    String uploadPath = "/upload/storage/v1/b/" + BUCKET + "/o";
    if ("POST".equals(method) && "/batch/storage/v1".equals(path)) {
      return batch(headers.get("content-type"), body);
    }
    if ("GET".equals(method) && path.equals("/storage/v1/b/" + BUCKET)) {
      return json(
          200,
          "{\"kind\":\"storage#bucket\",\"name\":\""
              + BUCKET
              + "\",\"timeCreated\":\"2024-01-01T00:00:00.000Z\"}");
    }
    if ("GET".equals(method) && path.equals(objectsPath)) {
      return list(query);
    }
    if ("GET".equals(method)
        && (path.startsWith(objectsPath + "/") || path.startsWith(downloadPath))) {
      String name =
          decode(
              path.startsWith(downloadPath)
                  ? path.substring(downloadPath.length())
                  : path.substring(objectsPath.length() + 1));
      byte[] data = objects.get(name);
      if (data == null) {
        return json(
            404,
            "{\"error\":{\"code\":404,\"message\":\"No such object\","
                + "\"errors\":[{\"reason\":\"notFound\",\"message\":\"No such object\"}]}}");
      }
      return "media".equals(query.get("alt"))
          ? media(headers.get("range"), data)
          : json(200, objectJson(name, data));
    }
    if ("POST".equals(method) && path.equals(objectsPath)) {
      // A metadata-only insert creates an empty object, for example a directory marker.
      String name = jsonField(new String(body, StandardCharsets.UTF_8), "name");
      objects.put(name, new byte[0]);
      return json(200, objectJson(name, new byte[0]));
    }
    if ("POST".equals(method) && path.equals(uploadPath)) {
      String name = query.get("name");
      if (name == null) {
        name = jsonField(new String(body, StandardCharsets.UTF_8), "name");
      }
      if ("multipart".equals(query.get("uploadType"))) {
        // The first part is the JSON metadata, the second part is the content.
        String type = headers.get("content-type");
        String boundary = "--" + type.substring(type.indexOf("boundary=") + 9).replace("\"", "");
        String[] parts = new String(body, StandardCharsets.ISO_8859_1).split(boundary);
        String content = parts[2].substring(parts[2].indexOf("\r\n\r\n") + 4);
        content = content.substring(0, content.length() - 2);
        byte[] data = content.getBytes(StandardCharsets.ISO_8859_1);
        objects.put(name, data);
        return json(200, objectJson(name, data));
      }
      if (!"resumable".equals(query.get("uploadType"))) {
        return unsupported(method, uri);
      }
      String id = "upload-" + uploadIds.incrementAndGet();
      uploadNames.put(id, name);
      uploads.put(id, new ByteArrayOutputStream());
      Response response = new Response(200, new byte[0]);
      response.headers.put(
          "Location",
          "https://www.googleapis.com" + uploadPath + "?uploadType=resumable&upload_id=" + id);
      return response;
    }
    if ("PUT".equals(method) && path.equals(uploadPath)) {
      String id = query.get("upload_id");
      ByteArrayOutputStream upload = uploads.get(id);
      upload.write(body);
      String range = headers.get("content-range");
      String total = range == null ? null : range.substring(range.indexOf('/') + 1);
      if (total == null || (!"*".equals(total) && Long.parseLong(total) == upload.size())) {
        String name = uploadNames.get(id);
        objects.put(name, upload.toByteArray());
        return json(200, objectJson(name, upload.toByteArray()));
      }
      Response response = new Response(308, new byte[0]);
      if (upload.size() > 0) {
        response.headers.put("Range", "bytes=0-" + (upload.size() - 1));
      }
      return response;
    }
    return unsupported(method, uri);
  }

  private Response unsupported(String method, URI uri) {
    unexpected.add(method + " " + uri);
    return json(
        400,
        "{\"error\":{\"code\":400,\"message\":\"Unsupported\","
            + "\"errors\":[{\"reason\":\"invalid\",\"message\":\"Unsupported\"}]}}");
  }

  /** Runs every part of a {@code multipart/mixed} batch request and returns the responses. */
  private Response batch(String contentType, byte[] body) throws IOException {
    batchRequests.incrementAndGet();
    String boundary = contentType.substring(contentType.indexOf("boundary=") + 9).replace("\"", "");
    String text = new String(body, StandardCharsets.ISO_8859_1);
    String responseBoundary = "batch_response_boundary";
    StringBuilder out = new StringBuilder();
    int index = 0;
    for (String part : text.split("--" + boundary)) {
      int start = part.indexOf("\r\n\r\n");
      if (part.startsWith("--") || start < 0) {
        continue;
      }
      String partHeaders = part.substring(0, start);
      String request = part.substring(start + 4);
      int headEnd = request.indexOf("\r\n\r\n");
      String head = headEnd < 0 ? request : request.substring(0, headEnd);
      String requestBody = headEnd < 0 ? "" : request.substring(headEnd + 4);
      if (requestBody.endsWith("\r\n")) {
        requestBody = requestBody.substring(0, requestBody.length() - 2);
      }
      String[] lines = head.split("\r\n");
      String[] requestLine = lines[0].split(" ");
      Map<String, String> headers = new HashMap<>();
      for (int i = 1; i < lines.length; i++) {
        int colon = lines[i].indexOf(':');
        if (colon > 0) {
          headers.put(
              lines[i].substring(0, colon).trim().toLowerCase(Locale.ROOT),
              lines[i].substring(colon + 1).trim());
        }
      }
      Response response =
          dispatch(
              requestLine[0],
              URI.create(requestLine[1]),
              headers,
              requestBody.getBytes(StandardCharsets.ISO_8859_1));
      String contentId = "";
      for (String line : partHeaders.split("\r\n")) {
        if (line.toLowerCase(Locale.ROOT).startsWith("content-id:")) {
          contentId = line.substring("content-id:".length()).trim();
        }
      }
      out.append("--").append(responseBoundary).append("\r\n");
      out.append("Content-Type: application/http\r\n");
      out.append("Content-ID: response-").append(contentId.isEmpty() ? ++index : contentId);
      out.append("\r\n\r\n");
      out.append("HTTP/1.1 ").append(response.status).append(" OK\r\n");
      for (Map.Entry<String, String> header : response.headers.entrySet()) {
        out.append(header.getKey()).append(": ").append(header.getValue()).append("\r\n");
      }
      out.append("Content-Length: ").append(response.body.length).append("\r\n\r\n");
      out.append(new String(response.body, StandardCharsets.ISO_8859_1)).append("\r\n");
    }
    out.append("--").append(responseBoundary).append("--\r\n");
    Response response = new Response(200, out.toString().getBytes(StandardCharsets.ISO_8859_1));
    response.headers.put("Content-Type", "multipart/mixed; boundary=" + responseBoundary);
    return response;
  }

  private Response list(Map<String, String> query) {
    String prefix = query.getOrDefault("prefix", "");
    String delimiter = query.get("delimiter");
    List<String> items = new ArrayList<>();
    Set<String> prefixes = new TreeSet<>();
    for (Map.Entry<String, byte[]> entry : new TreeMap<>(objects).entrySet()) {
      String name = entry.getKey();
      if (!name.startsWith(prefix)) {
        continue;
      }
      int next = delimiter == null ? -1 : name.indexOf(delimiter, prefix.length());
      if (next >= 0) {
        prefixes.add(name.substring(0, next + delimiter.length()));
      } else {
        items.add(objectJson(name, entry.getValue()));
      }
    }
    StringBuilder json = new StringBuilder("{\"kind\":\"storage#objects\"");
    if (!items.isEmpty()) {
      json.append(",\"items\":[").append(String.join(",", items)).append(']');
    }
    if (!prefixes.isEmpty()) {
      List<String> quoted = new ArrayList<>();
      prefixes.forEach(p -> quoted.add('"' + p + '"'));
      json.append(",\"prefixes\":[").append(String.join(",", quoted)).append(']');
    }
    return json(200, json.append('}').toString());
  }

  private static Response media(String range, byte[] data) {
    int start = 0;
    int end = data.length - 1;
    if (range != null && range.startsWith("bytes=")) {
      String[] bounds = range.substring("bytes=".length()).split("-", -1);
      start = Integer.parseInt(bounds[0]);
      if (!bounds[1].isEmpty()) {
        end = Math.min(end, Integer.parseInt(bounds[1]));
      }
    }
    byte[] content = new byte[Math.max(0, end - start + 1)];
    System.arraycopy(data, start, content, 0, content.length);
    Response response = new Response(range != null ? 206 : 200, content);
    response.headers.put("Content-Type", "application/octet-stream");
    if (range != null) {
      response.headers.put("Content-Range", "bytes " + start + "-" + end + "/" + data.length);
    }
    return response;
  }

  private static String objectJson(String name, byte[] data) {
    return "{\"kind\":\"storage#object\",\"bucket\":\""
        + BUCKET
        + "\",\"name\":\""
        + name
        + "\",\"size\":\""
        + data.length
        + "\",\"generation\":\"1\",\"metageneration\":\"1\","
        + "\"contentType\":\"application/octet-stream\","
        + "\"updated\":\"2024-01-01T00:00:00.000Z\",\"timeCreated\":\"2024-01-01T00:00:00.000Z\"}";
  }

  private static Response json(int status, String json) {
    Response response = new Response(status, json.getBytes(StandardCharsets.UTF_8));
    response.headers.put("Content-Type", "application/json; charset=UTF-8");
    return response;
  }

  private static String jsonField(String json, String field) {
    String key = "\"" + field + "\":\"";
    int start = json.indexOf(key) + key.length();
    return json.substring(start, json.indexOf('"', start));
  }

  private static Map<String, String> query(String raw) {
    Map<String, String> query = new HashMap<>();
    if (raw != null) {
      for (String pair : raw.split("&")) {
        int eq = pair.indexOf('=');
        query.put(
            decode(eq < 0 ? pair : pair.substring(0, eq)),
            eq < 0 ? "" : decode(pair.substring(eq + 1)));
      }
    }
    return query;
  }

  private static String decode(String value) {
    try {
      return URLDecoder.decode(value, "UTF-8");
    } catch (UnsupportedEncodingException e) {
      throw new IllegalStateException(e);
    }
  }

  static byte[] readAll(InputStream in) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    byte[] buffer = new byte[4096];
    for (int n = in.read(buffer); n >= 0; n = in.read(buffer)) {
      out.write(buffer, 0, n);
    }
    return out.toByteArray();
  }

  private static final class Response {
    private final int status;
    private final byte[] body;
    private final Map<String, String> headers = new LinkedHashMap<>();

    Response(int status, byte[] body) {
      this.status = status;
      this.body = body;
    }
  }
}
