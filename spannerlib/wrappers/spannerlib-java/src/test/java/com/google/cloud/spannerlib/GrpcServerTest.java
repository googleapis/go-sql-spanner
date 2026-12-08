/*
 * Copyright 2026 Google LLC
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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.cloud.spannerlib.v1.ConnectionStreamRequest;
import com.google.cloud.spannerlib.v1.ConnectionStreamResponse;
import com.google.cloud.spannerlib.v1.CreatePoolRequest;
import com.google.cloud.spannerlib.v1.ExecuteRequest;
import com.google.cloud.spannerlib.v1.InfoRequest;
import com.google.cloud.spannerlib.v1.SpannerLibGrpc;
import com.google.spanner.v1.ExecuteSqlRequest;
import io.grpc.ClientInterceptor;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.Status.Code;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import io.grpc.stub.StreamObserver;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringReader;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.ProxySelector;
import java.net.SocketAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Test;

public class GrpcServerTest {

  @Test
  public void testGrpcServerRequiresAuthentication() throws Exception {
    GrpcServer grpcServer = new GrpcServer();
    assertThrows(IllegalStateException.class, grpcServer::createAuthInterceptor);
    assertThrows(IllegalStateException.class, () -> grpcServer.createChannelBuilder("127.0.0.1:1"));

    ManagedChannel authenticatedChannel = null;
    ManagedChannel unauthenticatedChannel = null;
    try {
      String address = grpcServer.start();
      assertThrows(IllegalStateException.class, grpcServer::start);
      String token = grpcServer.getAuthToken();
      assertTrue(
          "Expected 43-char Base64URL token, got length " + token.length(),
          token.matches("^[A-Za-z0-9_-]{43}$"));

      // Verify server bound to a loopback address.
      int colonIndex = address.lastIndexOf(':');
      assertTrue("Expected host:port address, got: " + address, colonIndex > 0);
      String host = address.substring(0, colonIndex).replace("[", "").replace("]", "");
      assertTrue(
          "Expected loopback address, got: " + host,
          InetAddress.getByName(host).isLoopbackAddress());

      authenticatedChannel = grpcServer.createChannelBuilder(address).build();
      SpannerLibGrpc.SpannerLibBlockingStub authenticatedStub =
          SpannerLibGrpc.newBlockingStub(authenticatedChannel);
      assertNotNull(authenticatedStub.info(InfoRequest.getDefaultInstance()));

      unauthenticatedChannel = channelWithoutAuth(address);
      SpannerLibGrpc.SpannerLibBlockingStub unauthenticatedStub =
          SpannerLibGrpc.newBlockingStub(unauthenticatedChannel);
      StatusRuntimeException infoException =
          assertThrows(
              StatusRuntimeException.class,
              () -> unauthenticatedStub.info(InfoRequest.getDefaultInstance()));
      assertEquals(Code.UNAUTHENTICATED, infoException.getStatus().getCode());

      // Verify CreatePool (confused deputy sink) and streaming RPCs are also blocked.
      StatusRuntimeException createPoolException =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  unauthenticatedStub.createPool(
                      CreatePoolRequest.newBuilder()
                          .setConnectionString("projects/p/instances/i/databases/d")
                          .build()));
      assertEquals(Code.UNAUTHENTICATED, createPoolException.getStatus().getCode());

      StatusRuntimeException streamingException =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  unauthenticatedStub
                      .executeStreaming(
                          ExecuteRequest.newBuilder()
                              .setExecuteSqlRequest(
                                  ExecuteSqlRequest.newBuilder().setSql("SELECT 1").build())
                              .build())
                      .hasNext());
      assertEquals(Code.UNAUTHENTICATED, streamingException.getStatus().getCode());

      assertBidiStreamUnauthenticated(unauthenticatedChannel);

      String mutatedFirst = (token.charAt(0) == 'a' ? 'b' : 'a') + token.substring(1);
      String mutatedLast =
          token.substring(0, token.length() - 1)
              + (token.charAt(token.length() - 1) == 'a' ? 'b' : 'a');
      String[] rejectedHeaders = {
        "",
        "Bearer ",
        "Bearer wrong-token-0123456789abcdef",
        "Bearer " + mutatedFirst,
        "Bearer " + mutatedLast,
        "Bearer " + token.substring(0, token.length() - 1),
        "Bearer " + token + "x",
        "Bearer " + token + " ",
        "Bearer  " + token,
        " Bearer " + token,
        token,
        "Basic " + token,
        "bearer " + token,
      };
      for (String headerValue : rejectedHeaders) {
        assertRejectedHeader(address, headerValue);
      }

      Metadata duplicateHeaders = new Metadata();
      Metadata.Key<String> authKey =
          Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
      duplicateHeaders.put(authKey, "Bearer " + token);
      duplicateHeaders.put(authKey, "Bearer " + token);
      assertRejectedMetadata(address, duplicateHeaders);

      assertThrows(
          IllegalArgumentException.class, () -> grpcServer.createChannelBuilder("192.0.2.1:50051"));
      assertThrows(
          IllegalArgumentException.class, () -> grpcServer.createChannelBuilder("127.0.0.1:1"));
    } finally {
      shutdownChannelQuietly(authenticatedChannel);
      shutdownChannelQuietly(unauthenticatedChannel);
      grpcServer.stop();
      grpcServer.stop();
    }
    assertThrows(IllegalStateException.class, grpcServer::createAuthInterceptor);
    assertThrows(IllegalStateException.class, () -> grpcServer.createChannelBuilder("127.0.0.1:1"));
  }

  @Test
  public void testGrpcServerBypassesProxySelector() throws Exception {
    ProxySelector previousSelector = ProxySelector.getDefault();
    GrpcServer grpcServer = new GrpcServer();
    ManagedChannel directChannel = null;
    ManagedChannel proxiedChannel = null;
    try {
      ProxySelector unreachableProxySelector =
          new ProxySelector() {
            @Override
            public List<Proxy> select(URI uri) {
              return Collections.singletonList(
                  new Proxy(Proxy.Type.HTTP, new InetSocketAddress("127.0.0.1", 1)));
            }

            @Override
            public void connectFailed(URI uri, SocketAddress socketAddress, IOException error) {}
          };
      ProxySelector.setDefault(unreachableProxySelector);

      String address = grpcServer.start();

      // Verify a channel without proxyDetector(target -> null) fails via the installed
      // ProxySelector.
      proxiedChannel =
          ManagedChannelBuilder.forTarget(address)
              .usePlaintext()
              .intercept(grpcServer.createAuthInterceptor())
              .build();
      SpannerLibGrpc.SpannerLibBlockingStub proxiedStub =
          SpannerLibGrpc.newBlockingStub(proxiedChannel);
      StatusRuntimeException proxyFailure =
          assertThrows(
              StatusRuntimeException.class,
              () -> proxiedStub.info(InfoRequest.getDefaultInstance()));
      assertEquals(Code.UNAVAILABLE, proxyFailure.getStatus().getCode());

      directChannel = grpcServer.createChannelBuilder(address).build();
      SpannerLibGrpc.SpannerLibBlockingStub directStub =
          SpannerLibGrpc.newBlockingStub(directChannel);
      assertNotNull(directStub.info(InfoRequest.getDefaultInstance()));
    } finally {
      ProxySelector.setDefault(previousSelector);
      shutdownChannelQuietly(proxiedChannel);
      shutdownChannelQuietly(directChannel);
      grpcServer.stop();
    }
  }

  @Test
  public void testGrpcServerRestart() throws Exception {
    GrpcServer grpcServer = new GrpcServer();
    ManagedChannel staleTokenChannel = null;
    ManagedChannel channel = null;
    try {
      String firstAddress = grpcServer.start();
      ClientInterceptor firstInterceptor = grpcServer.createAuthInterceptor();
      grpcServer.stop();

      String secondAddress = grpcServer.start();
      if (!secondAddress.equals(firstAddress)) {
        assertThrows(
            IllegalArgumentException.class, () -> grpcServer.createChannelBuilder(firstAddress));
      }
      staleTokenChannel =
          ManagedChannelBuilder.forTarget(secondAddress)
              .usePlaintext()
              .proxyDetector(target -> null)
              .intercept(firstInterceptor)
              .build();
      SpannerLibGrpc.SpannerLibBlockingStub staleStub =
          SpannerLibGrpc.newBlockingStub(staleTokenChannel);
      StatusRuntimeException staleTokenException =
          assertThrows(
              StatusRuntimeException.class, () -> staleStub.info(InfoRequest.getDefaultInstance()));
      assertEquals(Code.UNAUTHENTICATED, staleTokenException.getStatus().getCode());

      channel = grpcServer.createChannelBuilder(secondAddress).build();
      SpannerLibGrpc.SpannerLibBlockingStub stub = SpannerLibGrpc.newBlockingStub(channel);
      assertNotNull(stub.info(InfoRequest.getDefaultInstance()));
    } finally {
      shutdownChannelQuietly(staleTokenChannel);
      shutdownChannelQuietly(channel);
      grpcServer.stop();
    }
  }

  @Test
  public void testValidateLoopbackAddress() {
    String[] validAddresses = {
      "127.0.0.1:50051",
      "127.0.1.2:65535",
      "127.255.255.254:1",
      "[::1]:50051",
      "[0:0:0:0:0:0:0:1]:8080",
      "[::ffff:127.0.0.1]:50051",
    };
    for (String address : validAddresses) {
      GrpcServer.validateLoopbackAddress(address);
    }

    String[] invalidAddresses = {
      null,
      "",
      "127.0.0.1",
      "127.0.0.1:",
      ":50051",
      "127.0.0.1:0",
      "127.0.0.1:00",
      "127.0.0.1:080",
      "127.0.0.1:65536",
      "127.0.0.1:+80",
      "127.0.0.1:-1",
      "127.0.0.1:abc",
      "localhost:50051",
      "127.1:50051",
      "0177.0.0.1:50051",
      "2130706433:50051",
      "127.00.0.1:50051",
      "127.0.0.256:50051",
      "0.0.0.0:50051",
      "192.0.2.1:50051",
      "::1:50051",
      "[::1:50051",
      "::1]:50051",
      "[[::1]]:50051",
      "[::1]]:50051",
      "[a:b]:50051",
      "[]:50051",
      "[127.0.0.1]:50051",
      "[::1%lo0]:50051",
      "[2001:db8::1]:50051",
      "[::ffff:192.0.2.1]:50051",
      "[::ffff:0127.0.0.1]:50051",
      "[::ffff:0177.0.0.1]:50051",
      "[::ffff:127.00.0.1]:50051",
      "127.0.0.1@192.0.2.1:50051",
      "127.0.0.1/path:50051",
      "127.0.0.1?x=1:50051",
      "127.0.0.1#frag:50051",
      " 127.0.0.1:50051",
      "127.0.0.1:50051\n",
    };
    for (String address : invalidAddresses) {
      assertThrows(
          "Expected rejection for: " + address,
          IllegalArgumentException.class,
          () -> GrpcServer.validateLoopbackAddress(address));
    }

    // Verify bracketed IPv6 literals remain bracketed when passed to InetAddress.getByName so
    // dot-prefixed inputs fail immediately as invalid IPv6 literals instead of hitting DNS.
    IllegalArgumentException ipv6LiteralException =
        assertThrows(
            IllegalArgumentException.class,
            () -> GrpcServer.validateLoopbackAddress("[.:127.0.0.1]:50051"));
    assertTrue(
        "Expected UnknownHostException cause, got: " + ipv6LiteralException.getCause(),
        ipv6LiteralException.getCause() instanceof UnknownHostException);
    assertTrue(
        "Expected invalid IPv6 literal error without DNS lookup, got: "
            + ipv6LiteralException.getCause().getMessage(),
        ipv6LiteralException.getCause().getMessage().contains("invalid IPv6 address literal"));
  }

  private static ManagedChannel channelWithoutAuth(String address) {
    return ManagedChannelBuilder.forTarget(address)
        .usePlaintext()
        .proxyDetector(target -> null)
        .build();
  }

  private static void assertRejectedHeader(String address, String headerValue)
      throws InterruptedException {
    Metadata headers = new Metadata();
    headers.put(Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER), headerValue);
    assertRejectedMetadata(address, headers);
  }

  private static void assertRejectedMetadata(String address, Metadata headers)
      throws InterruptedException {
    ManagedChannel channel =
        ManagedChannelBuilder.forTarget(address)
            .usePlaintext()
            .proxyDetector(target -> null)
            .intercept(MetadataUtils.newAttachHeadersInterceptor(headers))
            .build();
    try {
      SpannerLibGrpc.SpannerLibBlockingStub stub = SpannerLibGrpc.newBlockingStub(channel);
      StatusRuntimeException exception =
          assertThrows(
              StatusRuntimeException.class, () -> stub.info(InfoRequest.getDefaultInstance()));
      assertEquals(Code.UNAUTHENTICATED, exception.getStatus().getCode());
    } finally {
      shutdownChannelQuietly(channel);
    }
  }

  private static void assertBidiStreamUnauthenticated(ManagedChannel channel)
      throws InterruptedException {
    CountDownLatch done = new CountDownLatch(1);
    AtomicReference<Throwable> errorReference = new AtomicReference<>();
    SpannerLibGrpc.SpannerLibStub asyncStub = SpannerLibGrpc.newStub(channel);
    StreamObserver<ConnectionStreamRequest> requestObserver =
        asyncStub.connectionStream(
            new StreamObserver<ConnectionStreamResponse>() {
              @Override
              public void onNext(ConnectionStreamResponse value) {}

              @Override
              public void onError(Throwable throwable) {
                errorReference.set(throwable);
                done.countDown();
              }

              @Override
              public void onCompleted() {
                done.countDown();
              }
            });
    requestObserver.onNext(ConnectionStreamRequest.getDefaultInstance());
    assertTrue("Timed out waiting for stream rejection", done.await(15, TimeUnit.SECONDS));
    Throwable error = errorReference.get();
    assertTrue(
        "Expected StatusRuntimeException, got: " + error, error instanceof StatusRuntimeException);
    assertEquals(Code.UNAUTHENTICATED, ((StatusRuntimeException) error).getStatus().getCode());
  }

  private static void shutdownChannelQuietly(ManagedChannel channel) {
    if (channel != null) {
      try {
        channel.shutdownNow().awaitTermination(15, TimeUnit.SECONDS);
      } catch (InterruptedException exception) {
        Thread.currentThread().interrupt();
      }
    }
  }

  @Test
  public void testReadLastDiagnosticLine() {
    BufferedReader multiLineReader =
        new BufferedReader(new StringReader("first error line\nactual cause\n   \n"));
    assertEquals("actual cause", GrpcServer.readLastDiagnosticLine(multiLineReader, 1000));

    BufferedReader emptyReader = new BufferedReader(new StringReader("\n  \n"));
    assertNull(GrpcServer.readLastDiagnosticLine(emptyReader, 1000));
  }
}
