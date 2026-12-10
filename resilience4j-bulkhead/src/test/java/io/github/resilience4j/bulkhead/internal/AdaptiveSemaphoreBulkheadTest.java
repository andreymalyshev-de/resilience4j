/*
 *
 *  Copyright 2017: Robert Winkler, Lucas Lech
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 *
 */
package io.github.resilience4j.bulkhead.internal;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.bulkhead.event.BulkheadEvent;
import io.github.resilience4j.core.exception.AcquirePermissionCancelledException;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.IntToLongFunction;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AdaptiveSemaphoreBulkheadTest {

    private static final long MS = 1_000_000L;
    private static final int SAMPLES = 20;

    private SemaphoreBulkhead createBulkhead(int limit) {
        return createBulkhead(limit, Duration.ZERO);
    }

    private SemaphoreBulkhead createBulkhead(int limit, Duration wait) {
        return new SemaphoreBulkhead("adaptive-test", BulkheadConfig.custom()
                .maxConcurrentCalls(limit)
                .maxWaitDuration(wait)
                .adaptiveEnabled(true)
                .build());
    }

    private int limit(SemaphoreBulkhead bulkhead) {
        return bulkhead.getMetrics().getMaxAllowedConcurrentCalls();
    }

    private int available(SemaphoreBulkhead bulkhead) {
        return bulkhead.getMetrics().getAvailableConcurrentCalls();
    }

    private void changeLimit(SemaphoreBulkhead bulkhead, int newLimit) {
        bulkhead.changeConfig(BulkheadConfig.from(bulkhead.getBulkheadConfig())
                .maxConcurrentCalls(newLimit).build());
    }

    @Test
    void shouldHandleBasicAdaptiveBulkheadOperationsAndEvents() {
        SemaphoreBulkhead bulkhead = createBulkhead(2);
        List<BulkheadEvent.Type> events = new ArrayList<>();
        bulkhead.getEventPublisher()
                .onCallPermitted(event -> events.add(event.getEventType()))
                .onCallRejected(event -> events.add(event.getEventType()))
                .onCallFinished(event -> events.add(event.getEventType()));

        assertEquals("adaptive-test", bulkhead.getName());
        assertTrue(bulkhead.tryAcquirePermission());
        assertTrue(bulkhead.tryAcquirePermission());
        assertEquals(0, available(bulkhead));
        assertFalse(bulkhead.tryAcquirePermission());
        bulkhead.onComplete();
        assertEquals(1, available(bulkhead));
        bulkhead.onComplete();
        assertEquals(2, available(bulkhead));
        assertTrue(bulkhead.tryAcquirePermission());
        bulkhead.releasePermission();
        assertEquals(2, available(bulkhead));
        assertEquals(List.of(BulkheadEvent.Type.CALL_PERMITTED,
                BulkheadEvent.Type.CALL_PERMITTED, BulkheadEvent.Type.CALL_REJECTED,
                BulkheadEvent.Type.CALL_FINISHED, BulkheadEvent.Type.CALL_FINISHED,
                BulkheadEvent.Type.CALL_PERMITTED), events);
    }

    @Test
    void shouldRejectWhenPermissionWaitTimesOut() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(1, Duration.ofMillis(30));
        bulkhead.acquirePermission();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Boolean> result = executor.submit(() -> {
                long start = System.nanoTime();
                boolean acquired = bulkhead.tryAcquirePermission();
                assertFalse(acquired);
                assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(30));
                return acquired;
            });
            assertFalse(result.get(5, TimeUnit.SECONDS));
            assertEquals(0, available(bulkhead));
        } finally {
            bulkhead.releasePermission();
            executor.shutdownNow();
        }
        assertEquals(1, available(bulkhead));
    }

    @Test
    void shouldPreserveInterruptStatusWhenAdmissionIsCancelled() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(1, Duration.ofSeconds(30));
        bulkhead.acquirePermission();
        FutureTask<Boolean> result = new FutureTask<>(() -> {
            assertThrows(AcquirePermissionCancelledException.class, bulkhead::acquirePermission);
            return Thread.currentThread().isInterrupted();
        });
        Thread waiter = Thread.ofPlatform().daemon().start(result);
        try {
            Semaphore semaphore = (Semaphore) field(bulkhead, "semaphore").get(bulkhead);
            awaitCondition(semaphore::hasQueuedThreads, Duration.ofSeconds(5));
            waiter.interrupt();
            assertTrue(result.get(5, TimeUnit.SECONDS));
            assertEquals(0, available(bulkhead));
        } finally {
            waiter.interrupt();
            bulkhead.releasePermission();
            waiter.join(5000);
        }
        assertFalse(waiter.isAlive());
        assertEquals(1, available(bulkhead));
    }

    @Test
    void shouldChangeLimitAndWaitTimeWhileIdle() {
        SemaphoreBulkhead bulkhead = createBulkhead(3);
        changeLimit(bulkhead, 5);
        assertEquals(5, limit(bulkhead));
        assertEquals(5, available(bulkhead));
        bulkhead.changeConfig(BulkheadConfig.from(bulkhead.getBulkheadConfig())
                .maxConcurrentCalls(2).maxWaitDuration(Duration.ofMillis(50)).build());
        assertEquals(2, limit(bulkhead));
        assertEquals(2, available(bulkhead));
        assertEquals(Duration.ofMillis(50), bulkhead.getBulkheadConfig().getMaxWaitDuration());
    }

    @Test
    void shouldReduceLimitWithoutWaitingForRunningCalls() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(4);
        for (int i = 0; i < 4; i++) {
            assertTrue(bulkhead.tryAcquirePermission());
        }
        ExecutorService executor = Executors.newSingleThreadExecutor();
        int outstanding = 4;
        try {
            executor.submit(() -> changeLimit(bulkhead, 2)).get(5, TimeUnit.SECONDS);
            assertEquals(2, limit(bulkhead));
            assertEquals(0, available(bulkhead));
            assertFalse(bulkhead.tryAcquirePermission());
            bulkhead.onComplete();
            outstanding--;
            assertFalse(bulkhead.tryAcquirePermission());
            bulkhead.onComplete();
            outstanding--;
            assertFalse(bulkhead.tryAcquirePermission());
            bulkhead.onComplete();
            outstanding--;
            assertEquals(1, available(bulkhead));
            assertTrue(bulkhead.tryAcquirePermission());
            outstanding++;
            assertEquals(0, available(bulkhead));
        } finally {
            while (outstanding-- > 0) {
                bulkhead.onComplete();
            }
            executor.shutdownNow();
        }
        assertEquals(2, available(bulkhead));
    }

    @Test
    void shouldIncreaseLimitWhileCallsAreRunning() {
        SemaphoreBulkhead bulkhead = createBulkhead(1);
        bulkhead.acquirePermission();
        changeLimit(bulkhead, 3);
        assertEquals(2, available(bulkhead));
        assertTrue(bulkhead.tryAcquirePermission());
        assertTrue(bulkhead.tryAcquirePermission());
        assertFalse(bulkhead.tryAcquirePermission());
        for (int i = 0; i < 3; i++) {
            bulkhead.onComplete();
        }
        assertEquals(3, available(bulkhead));
    }

    @Test
    void shouldReleasePermitWhenDecoratedOperationThrows() {
        SemaphoreBulkhead bulkhead = createBulkhead(1);
        assertThrows(IllegalStateException.class, () -> bulkhead.executeSupplier(() -> {
            throw new IllegalStateException("test");
        }));
        assertEquals(1, available(bulkhead));
        assertEquals(42, bulkhead.executeSupplier(() -> 42).intValue());
        assertEquals(1, available(bulkhead));
    }

    @Test
    void shouldRejectDecoratedOperationWithoutExecutingIt() {
        SemaphoreBulkhead bulkhead = createBulkhead(1);
        bulkhead.acquirePermission();
        AtomicInteger executed = new AtomicInteger();
        try {
            assertThrows(BulkheadFullException.class, () -> bulkhead.executeRunnable(executed::incrementAndGet));
            assertEquals(0, executed.get());
            assertEquals(0, available(bulkhead));
        } finally {
            bulkhead.releasePermission();
        }
        assertEquals(1, available(bulkhead));
    }

    @Test
    void shouldKeepPermitsConsistentUnderConcurrentSynchronousLoad() throws Exception {
        exerciseConcurrentLoad(false);
        exerciseConcurrentLoad(true);
    }

    private void exerciseConcurrentLoad(boolean virtual) throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(4, Duration.ofSeconds(5));
        ExecutorService executor = virtual ? Executors.newVirtualThreadPerTaskExecutor()
                : Executors.newFixedThreadPool(8);
        AtomicInteger running = new AtomicInteger();
        AtomicInteger completed = new AtomicInteger();
        AtomicBoolean sawIncrease = new AtomicBoolean();
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < 8; i++) {
                futures.add(executor.submit(() -> {
                    start.await();
                    for (int j = 0; j < 100; j++) {
                        bulkhead.executeCallable(() -> {
                            running.incrementAndGet();
                            try {
                                Thread.sleep(8);
                                completed.incrementAndGet();
                            } finally {
                                running.decrementAndGet();
                            }
                            return null;
                        });
                        if (limit(bulkhead) > 4) {
                            sawIncrease.set(true);
                        }
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> future : futures) {
                future.get(20, TimeUnit.SECONDS);
            }
            assertEquals(800, completed.get());
            assertEquals(0, running.get());
            assertNotNull(latestSnapshot(bulkhead));
            assertTrue(sawIncrease.get());
            assertAllPermitsReturned(bulkhead);
        } finally {
            start.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void shouldKeepPermitsConsistentUnderManualConcurrentLoad() throws Exception {
        exerciseManualConcurrentLoad(false);
        exerciseManualConcurrentLoad(true);
    }

    private void exerciseManualConcurrentLoad(boolean virtual) throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(4, Duration.ofSeconds(5));
        ExecutorService executor = virtual ? Executors.newVirtualThreadPerTaskExecutor()
                : Executors.newFixedThreadPool(8);
        AtomicInteger running = new AtomicInteger();
        AtomicInteger completed = new AtomicInteger();
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < 8; i++) {
                futures.add(executor.submit(() -> {
                    start.await();
                    for (int j = 0; j < 100; j++) {
                        bulkhead.acquirePermission();
                        try {
                            int active = running.incrementAndGet();
                            try {
                                assertTrue(active <= 4);
                                Thread.yield();
                                completed.incrementAndGet();
                            } finally {
                                running.decrementAndGet();
                            }
                        } finally {
                            bulkhead.onComplete();
                        }
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> future : futures) {
                future.get(15, TimeUnit.SECONDS);
            }
            assertEquals(800, completed.get());
            assertEquals(0, running.get());
            assertEquals(limit(bulkhead), available(bulkhead));
        } finally {
            executor.shutdownNow();
        }
    }


    @Test
    void shouldKeepAdaptiveModeOptInAndValidateBounds() {
        assertFalse(BulkheadConfig.ofDefaults().isAdaptiveEnabled());
        assertFalse(Bulkhead.ofDefaults("fixed").isLatencyMeasurementEnabled());
        SemaphoreBulkhead bulkhead = createBulkhead(25);
        assertTrue(bulkhead.isLatencyMeasurementEnabled());
        assertTrue(BulkheadConfig.from(bulkhead.getBulkheadConfig()).build().isAdaptiveEnabled());
        assertThrows(IllegalArgumentException.class, () -> createBulkhead(0));
        assertThrows(IllegalArgumentException.class, () -> createBulkhead(101));
        assertEquals(0, BulkheadConfig.custom().maxConcurrentCalls(0).build().getMaxConcurrentCalls());
        assertEquals(101, BulkheadConfig.custom().maxConcurrentCalls(101).build().getMaxConcurrentCalls());
    }

    @Test
    void shouldMeasureAllNineSynchronousDecorators() throws Throwable {
        SemaphoreBulkhead bulkhead = createBulkhead(25);
        assertEquals(1, Bulkhead.decorateSupplier(bulkhead, () -> 1).get().intValue());
        assertEquals(1, Bulkhead.decorateCheckedSupplier(bulkhead, () -> 1).get().intValue());
        assertEquals(1, Bulkhead.decorateCallable(bulkhead, () -> 1).call().intValue());
        Bulkhead.decorateRunnable(bulkhead, () -> {}).run();
        Bulkhead.decorateCheckedRunnable(bulkhead, () -> {}).run();
        Bulkhead.<Integer>decorateConsumer(bulkhead, value -> {}).accept(1);
        Bulkhead.<Integer>decorateCheckedConsumer(bulkhead, value -> {}).accept(1);
        assertEquals(2, Bulkhead.<Integer, Integer>decorateFunction(bulkhead, value -> value + 1).apply(1).intValue());
        assertEquals(2, Bulkhead.<Integer, Integer>decorateCheckedFunction(bulkhead, value -> value + 1).apply(1).intValue());
        assertEquals(9L, field(metrics(bulkhead), "requestCount").getLong(metrics(bulkhead)));
        assertEquals(25, available(bulkhead));
    }

    @Test
    void shouldPublishSnapshotOnlyWhenTimeAndSampleThresholdsAreMet() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(25);
        Object metrics = metrics(bulkhead);
        for (int i = 0; i < 19; i++) {
            assertNull(record(metrics, 2, 10, 5, false));
        }
        ageWindow(metrics);
        Object snapshot = record(metrics, 2, 10, 5, false);
        assertNotNull(snapshot);
        assertEquals(0L, field(metrics, "requestCount").getLong(metrics));
        assertNull(record(metrics, 2, 10, 5, false));
        ageWindow(metrics);
        assertNull(record(metrics, 2, 10, 5, false));
        bulkhead = createBulkhead(25);
        metrics = metrics(bulkhead);
        for (int i = 0; i < 19; i++) {
            assertNull(record(metrics, 2, 10, 5, false));
        }
        field(metrics, "windowStart").setLong(metrics, System.nanoTime());
        assertNull(record(metrics, 2, 10, 5, false));
        ageWindow(metrics);
        assertNotNull(record(metrics, 2, 10, 5, false));
    }

    @Test
    void shouldCalculateOperationBaselineAndHistoricalLatency() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(25);
        Object first = window(bulkhead, 20, 10, 7, false);
        assertEquals(10 * MS, number(first, "M").longValue());
        assertEquals(30.0 * MS, number(first, "C").doubleValue(), 0.0);
        assertEquals(20.0 * MS, number(first, "P").doubleValue(), 0.0);
        assertEquals(10.0 * MS, number(first, "O").doubleValue(), 0.0);
        assertEquals(7.0, number(first, "actualConcurrency").doubleValue(), 0.0);
        assertTrue(Double.isNaN(number(first, "H").doubleValue()));
        Object second = window(bulkhead, 1, 8, 3, false);
        assertEquals(8 * MS, number(second, "M").longValue());
        assertEquals(30.0 * MS, number(second, "H").doubleValue(), 0.0);
    }

    @Test
    void shouldIncreaseOnlyWithHealthyLatencyAndAdmissionPressure() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(25);
        window(bulkhead, 0, 10, 5, false);
        assertEquals(25, limit(bulkhead));
        window(bulkhead, 0, 10, 25, false);
        assertEquals(26, limit(bulkhead));
        assertEquals(26, available(bulkhead));
    }

    @Test
    void shouldRecognizeWaitingAndRejectedRequestsAsAdmissionPressure() throws Exception {
        SemaphoreBulkhead waiting = createBulkhead(25);
        Object queued = window(waiting, 0, 10, 5, true);
        assertTrue((Boolean) accessor(queued, "admissionPressure"));
        assertEquals(26, limit(waiting));
        SemaphoreBulkhead delayed = createBulkhead(25);
        Object delayedSnapshot = window(delayed, 2, 10, 5, false);
        assertTrue((Boolean) accessor(delayedSnapshot, "admissionPressure"));
        assertEquals(26, limit(delayed));
        SemaphoreBulkhead rejected = createBulkhead(25);
        for (int i = 0; i < 25; i++) {
            rejected.acquirePermission();
        }
        assertFalse(rejected.tryAcquirePermission());
        for (int i = 0; i < 25; i++) {
            rejected.releasePermission();
        }
        Object rejectedSnapshot = window(rejected, 0, 10, 5, false);
        assertEquals(1L, number(rejectedSnapshot, "rejectedRequests").longValue());
        assertEquals(26, limit(rejected));
    }

    @Test
    void shouldPerformProgressiveReductionsThenRollbackAndUpdateBaseline() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(100);
        window(bulkhead, 0, 10, 50, false);
        window(bulkhead, 0, 100, 100, true);
        assertEquals(90, limit(bulkhead));
        window(bulkhead, 0, 100, 90, true);
        assertEquals(80, limit(bulkhead));
        window(bulkhead, 0, 100, 80, true);
        assertEquals(60, limit(bulkhead));
        window(bulkhead, 0, 100, 60, true);
        assertEquals(60, limit(bulkhead));
        assertEquals(10 * MS, minimum(bulkhead));
        window(bulkhead, 0, 102, 60, true);
        assertEquals(100, limit(bulkhead));
        assertEquals(101 * MS, minimum(bulkhead));
        assertEquals(100, available(bulkhead));
    }

    @Test
    void shouldKeepSuccessfulReductionAndResumeAdditiveIncrease() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(100);
        window(bulkhead, 0, 10, 50, false);
        window(bulkhead, 0, 100, 100, true);
        window(bulkhead, 0, 100, 90, true);
        assertEquals(80, limit(bulkhead));
        window(bulkhead, 0, 11, 80, true);
        assertEquals(80, limit(bulkhead));
        assertEquals(0, field(bulkhead, "probeBaseLimit").getInt(bulkhead));
        assertEquals(10 * MS, minimum(bulkhead));
        window(bulkhead, 0, 11, 80, true);
        assertEquals(81, limit(bulkhead));
    }

    @Test
    void shouldRestartProbeFromImprovedLimitIfLatencyRemainsHigh() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(100);
        window(bulkhead, 0, 10, 50, false);
        window(bulkhead, 0, 100, 100, true);
        window(bulkhead, 0, 100, 90, true);
        window(bulkhead, 0, 70, 80, true);
        assertEquals(72, limit(bulkhead));
        assertEquals(80, field(bulkhead, "probeBaseLimit").getInt(bulkhead));
        window(bulkhead, 0, 70, 72, true);
        assertEquals(64, limit(bulkhead));
        window(bulkhead, 0, 70, 64, true);
        assertEquals(48, limit(bulkhead));
        window(bulkhead, 0, 70, 48, true);
        window(bulkhead, 0, 70, 48, true);
        assertEquals(80, limit(bulkhead));
    }

    @Test
    void shouldNotRaiseBaselineWithoutActualConcurrencyReduction() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(100);
        window(bulkhead, 0, 10, 30, false);
        window(bulkhead, 0, 100, 30, false);
        window(bulkhead, 0, 100, 30, false);
        window(bulkhead, 0, 100, 30, false);
        window(bulkhead, 0, 100, 30, false);
        window(bulkhead, 0, 100, 30, false);
        assertEquals(100, limit(bulkhead));
        assertEquals(10 * MS, minimum(bulkhead));
    }

    @Test
    void shouldNotRaiseBaselineWhenLatencyIsUnstable() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(100);
        window(bulkhead, 0, 10, 50, false);
        window(bulkhead, 0, 100, 100, true);
        window(bulkhead, 0, 100, 90, true);
        window(bulkhead, 0, 100, 80, true);
        window(bulkhead, 0, 150, 60, true);
        window(bulkhead, 0, 100, 60, true);
        assertEquals(100, limit(bulkhead));
        assertEquals(10 * MS, minimum(bulkhead));
    }

    @Test
    void shouldRespectFiveWindowCooldownAfterRollback() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(25);
        window(bulkhead, 0, 10, 10, false);
        window(bulkhead, 0, 100, 25, true);
        window(bulkhead, 0, 100, 22, true);
        window(bulkhead, 0, 100, 20, true);
        window(bulkhead, 0, 100, 15, true);
        window(bulkhead, 0, 100, 15, true);
        assertEquals(25, limit(bulkhead));
        assertEquals(100 * MS, minimum(bulkhead));
        for (int i = 0; i < 5; i++) {
            window(bulkhead, 0, 100, 25, true);
            assertEquals(25, limit(bulkhead));
        }
        window(bulkhead, 0, 100, 25, true);
        assertEquals(26, limit(bulkhead));
    }

    @Test
    void shouldRespectBoundsAndSkipDuplicateProbeTargets() throws Exception {
        SemaphoreBulkhead upper = createBulkhead(100);
        window(upper, 0, 10, 100, true);
        assertEquals(100, limit(upper));
        SemaphoreBulkhead lower = createBulkhead(2);
        window(lower, 0, 10, 1, false);
        window(lower, 0, 100, 2, true);
        assertEquals(1, limit(lower));
        window(lower, 0, 100, 1, true);
        assertEquals(1, limit(lower));
        window(lower, 0, 100, 1, true);
        assertEquals(2, limit(lower));
        SemaphoreBulkhead minimum = createBulkhead(2);
        window(minimum, 0, 10, 1, false);
        window(minimum, 0, 100, 2, true);
        window(minimum, 0, 11, 1, true);
        assertEquals(1, limit(minimum));
        window(minimum, 0, 100, 1, true);
        assertEquals(1, limit(minimum));
        window(minimum, 0, 100, 1, true);
        window(minimum, 0, 100, 1, true);
        assertEquals(1, limit(minimum));
        assertEquals(100 * MS, minimum(minimum));
    }

    @Test
    void shouldDiscardOldSamplesAndResetControllerOnExternalConfigChange() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(25);
        window(bulkhead, 0, 10, 10, false);
        window(bulkhead, 0, 100, 25, true);
        assertEquals(22, limit(bulkhead));
        long t0 = System.nanoTime();
        bulkhead.acquirePermission();
        long t1 = System.nanoTime();
        changeLimit(bulkhead, 30);
        bulkhead.onComplete(t0, t1);
        Object metrics = metrics(bulkhead);
        assertEquals(0, field(bulkhead, "probeBaseLimit").getInt(bulkhead));
        assertEquals(0, field(bulkhead, "cooldownWindows").getInt(bulkhead));
        assertEquals(0L, field(metrics, "requestCount").getLong(metrics));
        assertNull(field(metrics, "latest").get(metrics));
        assertEquals(Long.MAX_VALUE, minimum(bulkhead));
        assertEquals(30, available(bulkhead));
        window(bulkhead, 0, 20, 10, false);
        assertEquals(20 * MS, minimum(bulkhead));
    }

    @Test
    void shouldTriggerControllerFromRealSynchronousCompletions() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(2);
        bulkhead.acquirePermission();
        try {
            for (int i = 0; i < 19; i++) {
                bulkhead.executeRunnable(() -> {});
            }
            assertEquals(2, limit(bulkhead));
            Thread.sleep(1100);
            bulkhead.executeRunnable(() -> {});
            assertEquals(3, limit(bulkhead));
            assertEquals(2, available(bulkhead));
            assertNotNull(field(metrics(bulkhead), "latest").get(metrics(bulkhead)));
        } finally {
            bulkhead.releasePermission();
        }
        assertEquals(3, available(bulkhead));
    }

    @Test
    void shouldMakeOneDecisionForConcurrentWindowCompletions() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(4, Duration.ofSeconds(5));
        Object metrics = metrics(bulkhead);
        for (int i = 0; i < 19; i++) {
            assertNull(record(metrics, 0, 10, 4, false));
        }
        ExecutorService executor = Executors.newFixedThreadPool(4);
        CountDownLatch entered = new CountDownLatch(4);
        CountDownLatch finish = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < 4; i++) {
                futures.add(executor.submit(() -> bulkhead.executeCallable(() -> {
                    entered.countDown();
                    assertTrue(finish.await(5, TimeUnit.SECONDS));
                    return null;
                })));
            }
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(0, available(bulkhead));
            ageWindow(metrics);
            finish.countDown();
            for (Future<?> future : futures) {
                future.get(10, TimeUnit.SECONDS);
            }
            assertEquals(5, limit(bulkhead));
            assertEquals(5, available(bulkhead));
            assertEquals(0L, field(metrics, "requestCount").getLong(metrics));
        } finally {
            finish.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void shouldNotCollectMeasurementsWhenAdaptiveModeIsDisabled() throws Exception {
        SemaphoreBulkhead bulkhead = new SemaphoreBulkhead("fixed", BulkheadConfig.custom()
                .maxConcurrentCalls(2).build());
        for (int i = 0; i < 25; i++) {
            bulkhead.executeRunnable(() -> {});
        }
        Object metrics = metrics(bulkhead);
        assertEquals(0L, field(metrics, "requestCount").getLong(metrics));
        assertNull(field(metrics, "latest").get(metrics));
        assertEquals(2, limit(bulkhead));
        assertEquals(2, available(bulkhead));
    }

    @Test
    void shouldReduceConcurrencyUnderRealCongestion() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(10, Duration.ofSeconds(5));
        establishBaseline(bulkhead, 30);
        long originalMinimum = minimum(bulkhead);
        List<Integer> observed = runWorkloadUntil(bulkhead, 16,
                active -> active >= 9 ? 120L : 30L,
                () -> {
                    Object snapshot = latestSnapshot(bulkhead);
                    return limit(bulkhead) < 10 && !probeActive(bulkhead)
                            && number(snapshot, "O").doubleValue() <= minimum(bulkhead) * 1.20;
                });
        assertTrue(observed.stream().anyMatch(value -> value < 10));
        assertTrue(minimum(bulkhead) <= originalMinimum);
        assertAllPermitsReturned(bulkhead);
    }

    @Test
    void shouldRestoreConcurrencyAfterIntrinsicOperationSlowdown() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(10, Duration.ofSeconds(5));
        establishBaseline(bulkhead, 20);
        long originalMinimum = minimum(bulkhead);
        List<Integer> observed = runWorkloadUntil(bulkhead, 16, active -> 80L,
                () -> limit(bulkhead) == 10 && !probeActive(bulkhead)
                        && minimum(bulkhead) > originalMinimum * 2);
        assertEquals(List.of(10, 9, 8, 6, 10), observed);
        assertTrue(minimum(bulkhead) >= 70 * MS);
        assertTrue(minimum(bulkhead) <= 95 * MS);
        assertAllPermitsReturned(bulkhead);
    }

    @Test
    void shouldStopProbingWhenLatencyBecomesHealthy() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(25);
        window(bulkhead, 0, 10, 10, false);
        window(bulkhead, 0, 100, 15, true);
        assertEquals(22, limit(bulkhead));
        assertTrue(probeActive(bulkhead));
        window(bulkhead, 0, 11, 15, true);
        assertEquals(22, limit(bulkhead));
        assertFalse(probeActive(bulkhead));
        assertEquals(10 * MS, minimum(bulkhead));
        window(bulkhead, 0, 11, 22, true);
        assertEquals(23, limit(bulkhead));
    }

    @Test
    void shouldPrioritizeOperationCongestionOverAdmissionWaiting() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(25);
        window(bulkhead, 0, 10, 10, false);
        window(bulkhead, 100, 10, 25, true);
        assertEquals(26, limit(bulkhead));
        window(bulkhead, 100, 50, 26, true);
        assertEquals(23, limit(bulkhead));
        assertTrue(probeActive(bulkhead));
    }

    @Test
    void shouldIgnoreRequestsStartedBeforeAdaptiveLimitChange() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(25);
        window(bulkhead, 0, 10, 10, false);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<?> oldCall = executor.submit(() -> bulkhead.executeCallable(() -> {
                entered.countDown();
                assertTrue(finish.await(5, TimeUnit.SECONDS));
                return null;
            }));
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            window(bulkhead, 0, 100, 25, true);
            assertEquals(22, limit(bulkhead));
            finish.countDown();
            oldCall.get(5, TimeUnit.SECONDS);
            Object metrics = metrics(bulkhead);
            assertEquals(0L, field(metrics, "requestCount").getLong(metrics));
            assertEquals(22, limit(bulkhead));
            bulkhead.executeRunnable(() -> {});
            assertEquals(1L, field(metrics, "requestCount").getLong(metrics));
            assertAllPermitsReturned(bulkhead);
        } finally {
            finish.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void shouldHandleAdaptiveModeChangesDuringExecution() throws Exception {
        SemaphoreBulkhead bulkhead = new SemaphoreBulkhead("fixed", BulkheadConfig.custom()
                .maxConcurrentCalls(4).build());
        bulkhead.executeRunnable(() -> setAdaptiveMode(bulkhead, true));
        assertTrue(bulkhead.isLatencyMeasurementEnabled());
        Object metrics = metrics(bulkhead);
        assertEquals(0L, field(metrics, "requestCount").getLong(metrics));
        bulkhead.executeRunnable(() -> {});
        assertEquals(1L, field(metrics, "requestCount").getLong(metrics));
        bulkhead.executeRunnable(() -> setAdaptiveMode(bulkhead, false));
        assertFalse(bulkhead.isLatencyMeasurementEnabled());
        assertEquals(0L, field(metrics, "requestCount").getLong(metrics));
        setAdaptiveMode(bulkhead, true);
        bulkhead.executeRunnable(() -> {
            setAdaptiveMode(bulkhead, false);
            setAdaptiveMode(bulkhead, true);
        });
        assertEquals(0L, field(metrics, "requestCount").getLong(metrics));
        assertNull(latestSnapshot(bulkhead));
        bulkhead.executeRunnable(() -> {});
        assertEquals(1L, field(metrics, "requestCount").getLong(metrics));
        assertAllPermitsReturned(bulkhead);
    }

    @Test
    void shouldAggregateHeterogeneousOperationLatencies() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(25);
        Object metrics = metrics(bulkhead);
        for (int i = 0; i < 18; i++) {
            assertNull(record(metrics, 2, 10, 5, false));
        }
        assertNull(record(metrics, 2, 1, 5, false));
        ageWindow(metrics);
        Object snapshot = record(metrics, 2, 99, 5, false);
        assertNotNull(snapshot);
        assertEquals(14 * MS, number(snapshot, "M").longValue());
        assertEquals(14.0 * MS, number(snapshot, "O").doubleValue(), 0.0);
        assertEquals(16.0 * MS, number(snapshot, "C").doubleValue(), 0.0);
    }

    @Test
    void shouldAdmitWaitingSynchronousRequestAfterLimitIncrease() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(1, Duration.ofSeconds(10));
        bulkhead.acquirePermission();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        try {
            Future<Integer> waiting = executor.submit(() -> bulkhead.executeCallable(() -> {
                entered.countDown();
                assertTrue(finish.await(5, TimeUnit.SECONDS));
                return 42;
            }));
            Semaphore semaphore = (Semaphore) field(bulkhead, "semaphore").get(bulkhead);
            awaitCondition(semaphore::hasQueuedThreads, Duration.ofSeconds(5));
            assertFalse(waiting.isDone());
            changeLimit(bulkhead, 2);
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            assertEquals(0, available(bulkhead));
            finish.countDown();
            assertEquals(42, waiting.get(5, TimeUnit.SECONDS).intValue());
            assertEquals(1, available(bulkhead));
        } finally {
            finish.countDown();
            bulkhead.releasePermission();
            executor.shutdownNow();
        }
        assertAllPermitsReturned(bulkhead);
    }

    @Test
    void shouldPreservePermitsDuringConcurrentAdaptiveAdjustments() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(4);
        ExecutorService executor = Executors.newFixedThreadPool(10);
        CountDownLatch entered = new CountDownLatch(4);
        CountDownLatch finish = new CountDownLatch(1);
        List<Future<?>> calls = new ArrayList<>();
        List<Future<?>> changes = new ArrayList<>();
        try {
            for (int i = 0; i < 4; i++) {
                calls.add(executor.submit(() -> bulkhead.executeCallable(() -> {
                    entered.countDown();
                    assertTrue(finish.await(10, TimeUnit.SECONDS));
                    return null;
                })));
            }
            assertTrue(entered.await(5, TimeUnit.SECONDS));
            for (int i = 0; i < 4; i++) {
                final int offset = i;
                changes.add(executor.submit(() -> {
                    for (int j = 0; j < 100; j++) {
                        changeLimit(bulkhead, 1 + (offset + j) % 6);
                    }
                }));
            }
            for (Future<?> change : changes) {
                change.get(5, TimeUnit.SECONDS);
            }
            changeLimit(bulkhead, 2);
            assertEquals(0, available(bulkhead));
            assertFalse(bulkhead.tryEnterBulkhead());
            finish.countDown();
            for (Future<?> call : calls) {
                call.get(5, TimeUnit.SECONDS);
            }
            assertEquals(2, limit(bulkhead));
            assertAllPermitsReturned(bulkhead);
        } finally {
            finish.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void shouldSerializeControllerAndExternalConfigChanges() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(4);
        Object metrics = metrics(bulkhead);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            for (int round = 0; round < 20; round++) {
                changeLimit(bulkhead, 4);
                for (int i = 0; i < 19; i++) {
                    assertNull(record(metrics, 0, 10, 4, true));
                }
                CountDownLatch entered = new CountDownLatch(1);
                CountDownLatch race = new CountDownLatch(1);
                try {
                    Future<?> completion = executor.submit(() -> bulkhead.executeCallable(() -> {
                        entered.countDown();
                        assertTrue(race.await(5, TimeUnit.SECONDS));
                        return null;
                    }));
                    assertTrue(entered.await(5, TimeUnit.SECONDS));
                    ageWindow(metrics);
                    Future<?> change = executor.submit(() -> {
                        assertTrue(race.await(5, TimeUnit.SECONDS));
                        changeLimit(bulkhead, 7);
                        return null;
                    });
                    race.countDown();
                    completion.get(5, TimeUnit.SECONDS);
                    change.get(5, TimeUnit.SECONDS);
                    assertEquals(7, limit(bulkhead));
                    assertEquals(0L, field(metrics, "requestCount").getLong(metrics));
                    assertNull(latestSnapshot(bulkhead));
                    assertFalse(probeActive(bulkhead));
                    assertAllPermitsReturned(bulkhead);
                } finally {
                    race.countDown();
                }
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void shouldPreserveExistingWaiterWhenWaitDurationChanges() throws Exception {
        SemaphoreBulkhead bulkhead = createBulkhead(1, Duration.ofSeconds(10));
        bulkhead.acquirePermission();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        boolean held = true;
        try {
            Future<Integer> waiting = executor.submit(() -> bulkhead.executeSupplier(() -> 42));
            Semaphore semaphore = (Semaphore) field(bulkhead, "semaphore").get(bulkhead);
            awaitCondition(semaphore::hasQueuedThreads, Duration.ofSeconds(5));
            bulkhead.changeConfig(BulkheadConfig.from(bulkhead.getBulkheadConfig())
                    .maxWaitDuration(Duration.ZERO).build());
            assertFalse(bulkhead.tryAcquirePermission());
            assertFalse(waiting.isDone());
            bulkhead.releasePermission();
            held = false;
            assertEquals(42, waiting.get(5, TimeUnit.SECONDS).intValue());
            assertAllPermitsReturned(bulkhead);
        } finally {
            if (held) {
                bulkhead.releasePermission();
            }
            executor.shutdownNow();
        }
    }

    private void setAdaptiveMode(SemaphoreBulkhead bulkhead, boolean enabled) {
        bulkhead.changeConfig(BulkheadConfig.from(bulkhead.getBulkheadConfig())
                .adaptiveEnabled(enabled).build());
    }

    private void assertAllPermitsReturned(SemaphoreBulkhead bulkhead) throws ReflectiveOperationException {
        int expected = limit(bulkhead);
        assertEquals(expected, available(bulkhead));
        int acquired = 0;
        try {
            for (int i = 0; i < expected; i++) {
                assertTrue(bulkhead.tryAcquirePermission());
                acquired++;
            }
            assertEquals(0, available(bulkhead));
            Semaphore semaphore = (Semaphore) field(bulkhead, "semaphore").get(bulkhead);
            assertFalse(semaphore.tryAcquire());
        } finally {
            while (acquired-- > 0) {
                bulkhead.releasePermission();
            }
        }
        assertEquals(expected, available(bulkhead));
    }

    private void awaitCondition(BooleanSupplier condition, Duration timeout) throws InterruptedException {
        long start = System.nanoTime();
        while (!condition.getAsBoolean() && System.nanoTime() - start < timeout.toNanos()) {
            Thread.sleep(5);
        }
        assertTrue(condition.getAsBoolean());
    }

    private Object latestSnapshot(SemaphoreBulkhead bulkhead) throws ReflectiveOperationException {
        Object metrics = metrics(bulkhead);
        return field(metrics, "latest").get(metrics);
    }

    private boolean probeActive(SemaphoreBulkhead bulkhead) throws ReflectiveOperationException {
        return field(bulkhead, "probeBaseLimit").getInt(bulkhead) != 0;
    }

    private void establishBaseline(SemaphoreBulkhead bulkhead, long operationMs) throws Exception {
        int initialLimit = limit(bulkhead);
        long start = System.nanoTime();
        while (latestSnapshot(bulkhead) == null && System.nanoTime() - start < 5_000 * MS) {
            bulkhead.executeCallable(() -> {
                Thread.sleep(operationMs);
                return null;
            });
        }
        assertNotNull(latestSnapshot(bulkhead));
        assertEquals(initialLimit, limit(bulkhead));
        assertTrue(minimum(bulkhead) >= operationMs * MS);
        assertTrue(minimum(bulkhead) <= (operationMs + 20) * MS);
    }

    @FunctionalInterface
    private interface CheckedCondition {
        boolean get() throws Exception;
    }

    private List<Integer> runWorkloadUntil(SemaphoreBulkhead bulkhead, int workers,
                                           IntToLongFunction operationTime,
                                           CheckedCondition condition) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(workers);
        AtomicBoolean stop = new AtomicBoolean();
        AtomicInteger running = new AtomicInteger();
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        List<Integer> observed = new ArrayList<>();
        observed.add(limit(bulkhead));
        ReentrantLock lock = (ReentrantLock) field(bulkhead, "lock").get(bulkhead);
        boolean reached = false;
        try {
            for (int i = 0; i < workers; i++) {
                futures.add(executor.submit(() -> {
                    start.await();
                    while (!stop.get()) {
                        bulkhead.executeCallable(() -> {
                            int active = running.incrementAndGet();
                            try {
                                Thread.sleep(operationTime.applyAsLong(active));
                            } finally {
                                running.decrementAndGet();
                            }
                            return null;
                        });
                    }
                    return null;
                }));
            }
            start.countDown();
            long begin = System.nanoTime();
            while (System.nanoTime() - begin < TimeUnit.SECONDS.toNanos(25)) {
                for (Future<?> future : futures) {
                    if (future.isDone()) {
                        future.get();
                    }
                }
                lock.lock();
                try {
                    int current = limit(bulkhead);
                    if (observed.getLast() != current) {
                        observed.add(current);
                    }
                    if (condition.get()) {
                        reached = true;
                        stop.set(true);
                        break;
                    }
                } finally {
                    lock.unlock();
                }
                Thread.sleep(5);
            }
        } finally {
            stop.set(true);
            start.countDown();
            try {
                for (Future<?> future : futures) {
                    future.get(10, TimeUnit.SECONDS);
                }
            } finally {
                executor.shutdownNow();
            }
        }
        assertTrue(reached, "Expected adaptation was not observed. Limits: " + observed);
        assertEquals(0, running.get());
        return observed;
    }

    private Object metrics(SemaphoreBulkhead bulkhead) throws ReflectiveOperationException {
        return field(bulkhead, "metrics").get(bulkhead);
    }

    private Field field(Object owner, String name) throws ReflectiveOperationException {
        Field field = owner.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    private Object accessor(Object snapshot, String name) throws ReflectiveOperationException {
        Method method = snapshot.getClass().getDeclaredMethod(name);
        method.setAccessible(true);
        return method.invoke(snapshot);
    }

    private Number number(Object snapshot, String name) throws ReflectiveOperationException {
        return (Number) accessor(snapshot, name);
    }

    private long minimum(SemaphoreBulkhead bulkhead) throws ReflectiveOperationException {
        Object metrics = metrics(bulkhead);
        return field(metrics, "minimum").getLong(metrics);
    }

    private void ageWindow(Object metrics) throws ReflectiveOperationException {
        field(metrics, "windowStart").setLong(metrics, System.nanoTime() - TimeUnit.SECONDS.toNanos(2));
    }

    private Object record(Object metrics, long permissionMs, long operationMs, int inFlight, boolean queued)
            throws ReflectiveOperationException {
        Method method = metrics.getClass().getDeclaredMethod("recordLatency", long.class,
                long.class, int.class, boolean.class);
        method.setAccessible(true);
        return method.invoke(metrics, permissionMs * MS, operationMs * MS, inFlight, queued);
    }

    private Object window(SemaphoreBulkhead bulkhead, long permissionMs, long operationMs, int inFlight,
                          boolean queued) throws ReflectiveOperationException {
        Object metrics = metrics(bulkhead);
        ReentrantLock lock = (ReentrantLock) field(bulkhead, "lock").get(bulkhead);
        lock.lock();
        try {
            for (int i = 0; i < SAMPLES - 1; i++) {
                assertNull(record(metrics, permissionMs, operationMs, inFlight, queued));
            }
            ageWindow(metrics);
            Object snapshot = record(metrics, permissionMs, operationMs, inFlight, queued);
            assertNotNull(snapshot);
            Method evaluate = bulkhead.getClass().getDeclaredMethod("evaluateLatencies", snapshot.getClass());
            evaluate.setAccessible(true);
            evaluate.invoke(bulkhead, snapshot);
            return snapshot;
        } finally {
            lock.unlock();
        }
    }
}
