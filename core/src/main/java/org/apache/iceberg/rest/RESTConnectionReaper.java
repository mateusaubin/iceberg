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

import java.lang.ref.WeakReference;
import java.util.Iterator;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManager;
import org.apache.hc.core5.util.TimeValue;
import org.apache.iceberg.relocated.com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Single shared daemon that sweeps every registered REST connection manager, closing expired and
 * idle connections. Replaces HttpClient5's per-client {@code evictIdleConnections} daemon (one
 * thread per pool) with one thread for the whole JVM.
 *
 * <p>Managers are held by {@link WeakReference}, so a closed or GC'd manager self-drops from the
 * registry on the next sweep; {@code closeExpired}/{@code closeIdle} on a closed manager are
 * no-ops. This reclaims orphaned (never-closed, never-leased-again) pools that TTL alone cannot.
 *
 * <p>ponytail: global singleton, fixed 30s sweep, no shutdown. Make sweep interval/opt-in
 * configurable and add lifecycle if it ships.
 */
class RESTConnectionReaper {

  private static final Logger LOG = LoggerFactory.getLogger(RESTConnectionReaper.class);
  private static final long LOOP_MILLIS = 250L;
  private static final RESTConnectionReaper INSTANCE = new RESTConnectionReaper();

  private final Queue<Reg> registry = new ConcurrentLinkedQueue<>();
  private volatile Thread daemon;

  private RESTConnectionReaper() {}

  static void register(PoolingHttpClientConnectionManager manager, long idleMillis) {
    INSTANCE.add(manager, idleMillis);
  }

  private void add(PoolingHttpClientConnectionManager manager, long idleMillis) {
    registry.add(new Reg(manager, idleMillis));
    ensureStarted();
  }

  private synchronized void ensureStarted() {
    if (daemon != null || registry.isEmpty()) {
      return;
    }

    Thread thread = new Thread(this::loop, "rest-connection-reaper");
    thread.setDaemon(true);
    thread.start();
    this.daemon = thread;
  }

  private void loop() {
    while (true) {
      try {
        Thread.sleep(LOOP_MILLIS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }

      sweep();
      if (shouldExit()) {
        return;
      }
    }
  }

  private synchronized boolean shouldExit() {
    if (registry.isEmpty()) {
      daemon = null;
      return true;
    }
    return false;
  }

  @VisibleForTesting
  Thread daemon() {
    return daemon;
  }

  @VisibleForTesting
  static long loopMillis() {
    return LOOP_MILLIS;
  }

  @VisibleForTesting
  static void sweepNow() {
    INSTANCE.sweep();
  }

  @VisibleForTesting
  int registrySize() {
    return registry.size();
  }

  @VisibleForTesting
  static RESTConnectionReaper instance() {
    return INSTANCE;
  }

  private void sweep() {
    Iterator<Reg> it = registry.iterator();
    while (it.hasNext()) {
      Reg reg = it.next();
      PoolingHttpClientConnectionManager manager = reg.ref.get();
      if (manager == null) {
        it.remove(); // GC'd or unreferenced
        continue;
      }

      try {
        manager.closeExpired();
        manager.closeIdle(TimeValue.ofMilliseconds(reg.idleMillis));
      } catch (RuntimeException e) {
        // closed manager throws nothing meaningful; log and keep going
        LOG.debug("Reaper sweep failed for a connection manager", e);
      }
    }
  }

  private static final class Reg {
    private final WeakReference<PoolingHttpClientConnectionManager> ref;
    private final long idleMillis;

    Reg(PoolingHttpClientConnectionManager manager, long idleMillis) {
      this.ref = new WeakReference<>(manager);
      this.idleMillis = idleMillis;
    }
  }
}
