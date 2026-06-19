/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.rest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockserver.integration.ClientAndServer.startClientAndServer;
import static org.mockserver.model.HttpRequest.request;
import static org.mockserver.model.HttpResponse.response;

import java.io.IOException;
import java.time.Duration;
import java.util.NavigableMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.core5.pool.PoolStats;
import org.apache.hc.core5.util.TimeValue;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.rest.auth.AuthSession;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.mockserver.configuration.ConfigurationProperties;
import org.mockserver.integration.ClientAndServer;

class TestRESTConnectionReaper {

  @Test
  void sweepClosesExpiredAndIdleOnRegisteredManager() {
    PoolingHttpClientConnectionManager manager = mock(PoolingHttpClientConnectionManager.class);

    RESTConnectionReaper.register(manager, 1000L);
    RESTConnectionReaper.sweepNow();

    verify(manager, atLeastOnce()).closeExpired();
    verify(manager, atLeastOnce()).closeIdle(TimeValue.ofMilliseconds(1000L));
  }

  @Test
  void deadWeakReferencesSelfDropFromRegistry() {
    PoolingHttpClientConnectionManager manager = mock(PoolingHttpClientConnectionManager.class);
    RESTConnectionReaper.register(manager, 1000L);
    int before = RESTConnectionReaper.instance().registrySize();

    // drop the only strong ref and force GC so the weak ref clears
    manager = null;
    System.gc();
    RESTConnectionReaper.sweepNow();

    assertThat(RESTConnectionReaper.instance().registrySize()).isLessThan(before);
  }

  @Test
  void daemonThreadShutdownAndRestart() {
    PoolingHttpClientConnectionManager manager = mock(PoolingHttpClientConnectionManager.class);
    RESTConnectionReaper.register(manager, 1000L);

    RESTConnectionReaper reaper = RESTConnectionReaper.instance();
    Thread daemon = reaper.daemon();
    assertThat(daemon).isNotNull();
    assertThat(daemon.isAlive()).isTrue();

    // drop reference and force GC
    manager = null;
    System.gc();

    // The daemon thread loop runs every 250ms. Wait for it to sweep, drop GC'd refs, and exit.
    Awaitility.await()
        .atMost(Duration.ofSeconds(5))
        .untilAsserted(
            () -> {
              assertThat(reaper.registrySize()).isZero();
              assertThat(reaper.daemon()).isNull();
            });

    assertThat(daemon.isAlive()).isFalse();

    // Re-register to verify it restarts a new daemon thread
    PoolingHttpClientConnectionManager manager2 = mock(PoolingHttpClientConnectionManager.class);
    RESTConnectionReaper.register(manager2, 1000L);
    try {
      Thread newDaemon = reaper.daemon();
      assertThat(newDaemon).isNotNull().isNotSameAs(daemon);
      assertThat(newDaemon.isAlive()).isTrue();
    } finally {
      manager2 = null;
      System.gc();
      Awaitility.await()
          .atMost(Duration.ofSeconds(5))
          .untilAsserted(() -> assertThat(reaper.daemon()).isNull());
    }
  }

  /**
   * Integration-style: N real {@link HTTPClient} instances, each with its own connection pool, all
   * registered against the single shared reaper. Each pool is populated with a real leased+released
   * socket against MockServer; then the one daemon drains every pool.
   *
   * <p>Set breakpoints in {@code RESTConnectionReaper.sweep()} and watch the registry hold N
   * managers, each going from available=1 to available=0 on one sweep.
   */
  @Test
  void singleDaemonDrainsManyPerClientPools() throws IOException {
    int clientCount = 8;
    long bandMillis = 250L;
    long jitterMillis = 200L;

    ConfigurationProperties.logLevel("WARN"); // silence MockServer's per-request INFO logs

    try (ClientAndServer server = startClientAndServer()) {
      // small delay so parallel requests overlap and actually open several pooled connections
      server
          .when(request().withMethod("HEAD").withPath("/ping"))
          .respond(response().withDelay(TimeUnit.MILLISECONDS, 100));
      String uri = String.format("http://127.0.0.1:%d", server.getPort());

      // sorted by idle interval (the key); per-client band keeps keys collision-free
      NavigableMap<Long, HTTPClient> clientsByIdle = Maps.newTreeMap();
      try {
        // build N clients (N pools), each with a distinct jittered idle interval so they expire at
        // different times; each registers its manager with the shared reaper
        for (int i = 0; i < clientCount; i++) {
          long idleMillis =
              (i + 1) * bandMillis + ThreadLocalRandom.current().nextLong(jitterMillis);
          clientsByIdle.put(
              idleMillis,
              HTTPClient.builder(
                      ImmutableMap.of(
                          HTTPClient.REST_CONNECTION_MAX_IDLE_TIME_MS, String.valueOf(idleMillis)))
                  .uri(uri)
                  .withAuthSession(AuthSession.EMPTY)
                  .build());
        }

        // populate each pool: fire a random (<8) number of parallel requests per client, each
        // leasing a connection that returns to the pool idle once done
        ExecutorService executor = Executors.newCachedThreadPool();
        try {
          CompletableFuture<?>[] futures =
              clientsByIdle.values().stream()
                  .flatMap(
                      client ->
                          IntStream.range(0, ThreadLocalRandom.current().nextInt(1, 8))
                              .mapToObj(
                                  r ->
                                      CompletableFuture.runAsync(
                                          () ->
                                              client.head("ping", ImmutableMap.of(), unused -> {}),
                                          executor)))
                  .toArray(CompletableFuture[]::new);
          CompletableFuture.allOf(futures).join();
        } finally {
          executor.shutdown();
        }

        clientsByIdle
            .values()
            .forEach(
                client -> {
                  assertThat(client.poolStats().getAvailable()).isGreaterThanOrEqualTo(1);
                  assertThat(client.poolStats().getLeased()).isZero();
                });

        System.out.printf("pool stats: reaper loop=%dms%n", RESTConnectionReaper.loopMillis());

        // single shared daemon sweeps all N managers; pools drain as each one's idle interval
        // elapses, so they wink out at staggered times
        Awaitility.await()
            .atMost(Duration.ofSeconds(30))
            .untilAsserted(
                () -> {
                  StringBuilder line = new StringBuilder("pool stats:");
                  clientsByIdle.forEach(
                      (idle, client) -> {
                        PoolStats stats = client.poolStats();
                        String entry =
                            String.format(
                                " [idle=%4dms avail=%d leased=%d]",
                                idle, stats.getAvailable(), stats.getLeased());
                        // fixed-width blank for fully drained pools, keeps columns aligned
                        if (stats.getAvailable() == 0 && stats.getLeased() == 0) {
                          entry = " ".repeat(entry.length());
                        }

                        line.append(entry);
                      });

                  System.out.println(line);
                  clientsByIdle
                      .values()
                      .forEach(client -> assertThat(client.poolStats().getAvailable()).isZero());
                });
      } finally {
        for (HTTPClient client : clientsByIdle.values()) {
          client.close();
        }
      }
    }
  }
}
