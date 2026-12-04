/*
 * Copyright 2025 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.spannerlib;

import com.sun.jna.SpannerLibPlatformDetector;
import io.grpc.ClientInterceptor;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.stub.MetadataUtils;
import java.io.BufferedReader;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystemNotFoundException;
import java.nio.file.Paths;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Manages the lifecycle of the {@code spannerlib_grpc_server} sidecar child process.
 *
 * <p>On startup, this class generates a random per-session bearer token, passes it to the sidecar
 * over stdin (keeping stdin open so the sidecar exits automatically if the host application dies),
 * reads and validates the bound loopback address from stderr, and provides authenticated channels
 * attaching the bearer token via gRPC metadata.
 */
class GrpcServer {
  private static final String STARTUP_PREFIX = "Starting gRPC server on ";
  private static final long STARTUP_TIMEOUT_MS = TimeUnit.SECONDS.toMillis(10);
  private static final long DIAGNOSTIC_READ_TIMEOUT_MS = TimeUnit.SECONDS.toMillis(1);
  private static final Metadata.Key<String> AUTHORIZATION_KEY =
      Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
  private static final SecureRandom SECURE_RANDOM = new SecureRandom();

  private final Object lifecycleLock = new Object();
  private Process process;
  private OutputStream processStdin;
  private String authToken;
  private String boundAddress;

  GrpcServer() throws IOException {}

  /** Starts the SpannerLib gRPC server as a child process and returns the address of the server. */
  String start() throws IOException {
    synchronized (lifecycleLock) {
      Process currentProcess = this.process;
      if (currentProcess != null && currentProcess.isAlive()) {
        throw new IllegalStateException("gRPC server is already started");
      }
      // Clean up any leftover handles from a previous process that exited unexpectedly.
      closeQuietly(this.processStdin);
      this.processStdin = null;
      this.process = null;
      this.authToken = null;
      this.boundAddress = null;

      String token = generateAuthToken();
      Process startedProcess = startServerProcess(resolveServerBinaryPath());
      this.process = startedProcess;
      BufferedReader reader = null;
      boolean handedOffToDrainThread = false;
      try {
        this.processStdin = startedProcess.getOutputStream();
        reader =
            new BufferedReader(
                new InputStreamReader(startedProcess.getInputStream(), StandardCharsets.UTF_8));
        writeAuthToken(this.processStdin, token, reader);
        String address = readStartupAddressWithTimeout(reader, STARTUP_TIMEOUT_MS);
        try {
          validateLoopbackAddress(address);
        } catch (IllegalArgumentException exception) {
          throw new IOException(exception.getMessage(), exception);
        }
        this.authToken = token;
        this.boundAddress = address;
        drainStreamAsync(reader);
        handedOffToDrainThread = true;
        return address;
      } catch (Throwable throwable) {
        // Stop/destroy the child first so any blocked readLine() sees EOF before closing reader.
        stop();
        if (!handedOffToDrainThread) {
          closeQuietly(reader);
        }
        throw throwable;
      }
    }
  }

  private static String resolveServerBinaryPath() throws IOException {
    String prefix = SpannerLibPlatformDetector.getNativeLibraryResourcePrefix();
    String name = String.format("%s/grpc_server", prefix);
    URL resource = ClassLoader.getSystemClassLoader().getResource(name);
    if (resource == null) {
      throw new IOException(String.format("Unable to find %s", name));
    }
    try {
      return Paths.get(resource.toURI()).toString();
    } catch (URISyntaxException | FileSystemNotFoundException exception) {
      return resource.getFile();
    }
  }

  private static Process startServerProcess(String binaryPath) throws IOException {
    ProcessBuilder processBuilder = new ProcessBuilder();
    processBuilder.command(binaryPath, "--auth-token-stdin", "localhost:0", "tcp");
    processBuilder.redirectErrorStream(true);
    return processBuilder.start();
  }

  private static void writeAuthToken(OutputStream stdin, String token, BufferedReader outputReader)
      throws IOException {
    IOException writeException = null;
    byte[] tokenBytes = (token + "\n").getBytes(StandardCharsets.US_ASCII);
    try {
      stdin.write(tokenBytes);
      stdin.flush();
    } catch (IOException exception) {
      writeException = exception;
    } finally {
      Arrays.fill(tokenBytes, (byte) 0);
    }
    if (writeException != null) {
      // If the child exited right away (for example with a startup error), writing the token to
      // stdin fails with a broken pipe. Check output briefly for the child's error message.
      String diagnostic = readLastDiagnosticLine(outputReader, DIAGNOSTIC_READ_TIMEOUT_MS);
      if (diagnostic != null) {
        throw new IOException(
            "Failed to pass authentication token to gRPC server: " + diagnostic, writeException);
      }
      throw writeException;
    }
  }

  static void validateLoopbackAddress(String address) {
    if (address == null || address.isEmpty()) {
      throw new IllegalArgumentException("Invalid gRPC loopback address: " + address);
    }
    for (int i = 0; i < address.length(); i++) {
      char character = address.charAt(i);
      if (Character.isWhitespace(character)
          || Character.isISOControl(character)
          || character == '@'
          || character == '/'
          || character == '?'
          || character == '#'
          || character == '%') {
        throw new IllegalArgumentException("Invalid gRPC loopback address: " + address);
      }
    }
    int colonIndex = address.lastIndexOf(':');
    if (colonIndex <= 0 || colonIndex == address.length() - 1) {
      throw new IllegalArgumentException("Invalid gRPC loopback address: " + address);
    }
    String host = address.substring(0, colonIndex);
    String portText = address.substring(colonIndex + 1);
    if (!isValidTcpPort(portText)) {
      throw new IllegalArgumentException("Invalid gRPC loopback address port: " + address);
    }

    if (host.startsWith("[") || host.endsWith("]")) {
      if (!host.startsWith("[") || !host.endsWith("]")) {
        throw new IllegalArgumentException("Invalid gRPC loopback address: " + address);
      }
      String innerHost = host.substring(1, host.length() - 1);
      if (!isLiteralIPv6Chars(innerHost)) {
        throw new IllegalArgumentException("Invalid gRPC loopback address: " + address);
      }
      verifyLoopbackLiteral("[" + innerHost + "]", address);
      return;
    }

    if (!isCanonicalIPv4(host)) {
      throw new IllegalArgumentException("Invalid gRPC loopback address: " + address);
    }
    verifyLoopbackLiteral(host, address);
  }

  // Expects an already character-validated IPv4 or bracketed IPv6 literal so InetAddress.getByName
  // parses the numeric address directly without performing a DNS lookup.
  private static void verifyLoopbackLiteral(String literalIp, String originalAddress) {
    try {
      if (!InetAddress.getByName(literalIp).isLoopbackAddress()) {
        throw new IllegalArgumentException(
            "Refusing non-loopback gRPC server address: " + originalAddress);
      }
    } catch (UnknownHostException exception) {
      throw new IllegalArgumentException(
          "Invalid gRPC loopback address: " + originalAddress, exception);
    }
  }

  private static boolean isValidTcpPort(String portText) {
    if (portText.isEmpty()
        || portText.length() > 5
        || (portText.length() > 1 && portText.charAt(0) == '0')) {
      return false;
    }
    int port = 0;
    for (int i = 0; i < portText.length(); i++) {
      char character = portText.charAt(i);
      if (character < '0' || character > '9') {
        return false;
      }
      port = port * 10 + (character - '0');
    }
    return port >= 1 && port <= 65535;
  }

  private static boolean isCanonicalIPv4(String host) {
    String[] parts = host.split("\\.", -1);
    if (parts.length != 4) {
      return false;
    }
    for (String part : parts) {
      if (part.isEmpty() || part.length() > 3 || (part.length() > 1 && part.charAt(0) == '0')) {
        return false;
      }
      int octet = 0;
      for (int i = 0; i < part.length(); i++) {
        char character = part.charAt(i);
        if (character < '0' || character > '9') {
          return false;
        }
        octet = octet * 10 + (character - '0');
      }
      if (octet > 255) {
        return false;
      }
    }
    return true;
  }

  private static boolean isLiteralIPv6Chars(String host) {
    boolean hasColon = false;
    int lastColonIndex = -1;
    boolean hasDot = false;
    for (int i = 0; i < host.length(); i++) {
      char character = host.charAt(i);
      if (character == ':') {
        hasColon = true;
        lastColonIndex = i;
      } else if (character == '.') {
        hasDot = true;
      } else if (!((character >= '0' && character <= '9')
          || (character >= 'a' && character <= 'f')
          || (character >= 'A' && character <= 'F'))) {
        return false;
      }
    }
    if (!hasColon) {
      return false;
    }
    if (hasDot && !isCanonicalIPv4(host.substring(lastColonIndex + 1))) {
      return false;
    }
    return true;
  }

  String getAuthToken() {
    synchronized (lifecycleLock) {
      if (this.authToken == null || this.process == null || !this.process.isAlive()) {
        throw new IllegalStateException("gRPC server has not been started");
      }
      return this.authToken;
    }
  }

  ClientInterceptor createAuthInterceptor() {
    return createAuthInterceptor(getAuthToken());
  }

  private static ClientInterceptor createAuthInterceptor(String token) {
    Metadata headers = new Metadata();
    headers.put(AUTHORIZATION_KEY, "Bearer " + token);
    return MetadataUtils.newAttachHeadersInterceptor(headers);
  }

  ManagedChannelBuilder<?> createChannelBuilder(String address) {
    validateLoopbackAddress(address);
    String token;
    synchronized (lifecycleLock) {
      if (this.authToken == null
          || this.boundAddress == null
          || this.process == null
          || !this.process.isAlive()) {
        throw new IllegalStateException("gRPC server has not been started");
      }
      if (!this.boundAddress.equals(address)) {
        throw new IllegalArgumentException(
            "Refusing to send authentication token to unexpected address: " + address);
      }
      token = this.authToken;
    }
    return ManagedChannelBuilder.forTarget(address)
        .usePlaintext()
        // Never send local sidecar requests or bearer tokens through the JVM ProxySelector.
        .proxyDetector(target -> null)
        .intercept(createAuthInterceptor(token));
  }

  private static String generateAuthToken() {
    byte[] bytes = new byte[32];
    try {
      SECURE_RANDOM.nextBytes(bytes);
      return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    } finally {
      Arrays.fill(bytes, (byte) 0);
    }
  }

  private interface ReaderTask {
    void run() throws IOException;
  }

  private static boolean awaitReaderLoop(String threadName, long timeoutMillis, ReaderTask task)
      throws IOException {
    if (timeoutMillis <= 0) {
      throw new IllegalArgumentException("timeoutMillis must be > 0");
    }
    AtomicReference<Throwable> errorReference = new AtomicReference<>();
    Thread readerThread =
        new Thread(
            () -> {
              try {
                task.run();
              } catch (Throwable throwable) {
                errorReference.set(throwable);
              }
            },
            threadName);
    readerThread.setDaemon(true);
    readerThread.start();
    try {
      readerThread.join(timeoutMillis);
    } catch (InterruptedException exception) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted while reading from gRPC server", exception);
    }
    if (readerThread.isAlive()) {
      return false;
    }
    Throwable error = errorReference.get();
    if (error != null) {
      if (error instanceof IOException) {
        throw (IOException) error;
      }
      if (error instanceof RuntimeException) {
        throw (RuntimeException) error;
      }
      if (error instanceof Error) {
        throw (Error) error;
      }
      throw new IOException("Failed while reading from gRPC server", error);
    }
    return true;
  }

  static String readLastDiagnosticLine(BufferedReader reader, long timeoutMillis) {
    AtomicReference<String> lastLineReference = new AtomicReference<>();
    try {
      awaitReaderLoop(
          "spannerlib-grpc-server-diagnostic",
          timeoutMillis,
          () -> {
            String line;
            while ((line = reader.readLine()) != null) {
              if (!line.trim().isEmpty()) {
                lastLineReference.set(line);
              }
            }
          });
    } catch (IOException ignored) {
      // Ignore errors reading diagnostics so the caller preserves the original write failure.
    }
    return lastLineReference.get();
  }

  private static String readStartupAddressWithTimeout(BufferedReader reader, long timeoutMillis)
      throws IOException {
    AtomicReference<String> addressReference = new AtomicReference<>();
    boolean completed =
        awaitReaderLoop(
            "spannerlib-grpc-server-startup",
            timeoutMillis,
            () -> {
              String lastLine = null;
              String line;
              while ((line = reader.readLine()) != null) {
                lastLine = line;
                int prefixIndex = line.indexOf(STARTUP_PREFIX);
                if (prefixIndex >= 0) {
                  String address = line.substring(prefixIndex + STARTUP_PREFIX.length()).trim();
                  if (!address.isEmpty()) {
                    addressReference.set(address);
                    return;
                  }
                }
              }
              throw new IOException(
                  lastLine == null
                      ? "gRPC server exited before printing startup address"
                      : "Failed to read gRPC address: " + lastLine);
            });
    if (!completed) {
      throw new IOException("Timed out waiting for gRPC server startup address");
    }
    String address = addressReference.get();
    if (address == null || address.isEmpty()) {
      throw new IOException("Failed to read gRPC address");
    }
    return address;
  }

  private static void drainStreamAsync(BufferedReader reader) {
    Thread drainThread =
        new Thread(
            () -> {
              try (BufferedReader autoClose = reader) {
                char[] buffer = new char[4096];
                while (autoClose.read(buffer) != -1) {
                  // Discard output to prevent the child process from blocking on a full pipe.
                }
              } catch (IOException ignored) {
                // Stream closed during shutdown.
              }
            },
            "spannerlib-grpc-server-drain");
    drainThread.setDaemon(true);
    drainThread.start();
  }

  private static void closeQuietly(Closeable closeable) {
    if (closeable != null) {
      try {
        closeable.close();
      } catch (IOException ignored) {
        // Ignore stream close errors during shutdown/cleanup.
      }
    }
  }

  /** Stops the child process. */
  void stop() {
    synchronized (lifecycleLock) {
      closeQuietly(this.processStdin);
      this.processStdin = null;
      Process currentProcess = this.process;
      this.process = null;
      this.authToken = null;
      this.boundAddress = null;
      if (currentProcess != null) {
        try {
          if (!currentProcess.waitFor(1, TimeUnit.SECONDS)) {
            currentProcess.destroy();
            if (!currentProcess.waitFor(1, TimeUnit.SECONDS)) {
              currentProcess.destroyForcibly();
              currentProcess.waitFor(1, TimeUnit.SECONDS);
            }
          }
        } catch (InterruptedException exception) {
          Thread.currentThread().interrupt();
          currentProcess.destroyForcibly();
        }
      }
    }
  }
}
