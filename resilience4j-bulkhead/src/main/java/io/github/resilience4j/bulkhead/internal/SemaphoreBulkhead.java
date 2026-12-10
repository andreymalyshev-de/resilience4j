/*
 *
 *  Copyright 2017 Robert Winkler, Lucas Lech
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
import io.github.resilience4j.bulkhead.event.BulkheadOnCallFinishedEvent;
import io.github.resilience4j.bulkhead.event.BulkheadOnCallPermittedEvent;
import io.github.resilience4j.bulkhead.event.BulkheadOnCallRejectedEvent;
import io.github.resilience4j.core.EventConsumer;
import io.github.resilience4j.core.EventProcessor;
import io.github.resilience4j.core.exception.AcquirePermissionCancelledException;
import io.github.resilience4j.core.lang.Nullable;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

import static java.util.Collections.emptyMap;
import static java.util.Objects.requireNonNull;

/**
 * A Bulkhead implementation based on a semaphore.
 */
public class SemaphoreBulkhead implements Bulkhead {

    private record LatencyWindow(
            long endTime,
            long count,
            long totalLatency
    ) {}

    // M - Minimum latency reference
    // H - Historical total latency, per se 30s window
    // C - Current total latency, C = P + O per se 1s window
    // P - Average permission waiting, per se 1s window
    // 0 - Average operation latency, per se 1s window
    private record LatencySnapshot(
            long M,
            double H,
            double C,
            double P,
            double O,
            double actualConcurrency,
            int peakConcurrency,
            long rejectedRequests,
            boolean admissionPressure
    ) {}

    private static final String CONFIG_MUST_NOT_BE_NULL = "Config must not be null";
    private static final String TAGS_MUST_NOTE_BE_NULL = "Tags must not be null";

    private final String name;
    private final ExtendedSemaphore semaphore;
    private final BulkheadMetrics metrics;
    private final BulkheadEventProcessor eventProcessor;
    private final ConcurrentLinkedQueue<PendingPermission> pendingPermissions =
            new ConcurrentLinkedQueue<>();
    private final AtomicInteger grantsInProgress = new AtomicInteger();

    private final ReentrantLock lock = new ReentrantLock();
    private final Map<String, String> tags;
    @SuppressWarnings("squid:S3077")
    // this object is immutable and we replace ref entirely during config change.
    private volatile BulkheadConfig config;


    // below: ADJUSTABLE values for limitation controlling logic

    // O can exceed M by 20% before triggering a downward probe.
    private static final double LATENCY_TOLERANCE = 0.20;
    // reduction of O by at least 10% is considered significant.
    private static final double PROBE_IMPROVEMENT = 0.10;
    private static final int[] PROBE_REDUCTIONS = {10, 20, 40};
    private static final double MIN_PROBE_CONCURRENCY_DROP = 0.10;

    // Minimum actual concurrency reduction required to (if >= 0.25 decrease, but no improvements -> increase M)
    // consider increasing M if O remains approximately unchanged.
    private static final double BASELINE_CONCURRENCY_DROP = 0.25;

    // Number of observation windows at the final probe limit
    // required to evaluate a baseline update.
    private static final int BASELINE_WINDOWS = 2;

    // Number of snapshots during which no limit adjustments
    // are performed after rollback.
    private static final int COOLDOWN_WINDOWS = 5;

    // prevent the controller from stopping all admissions.
    private static final int MIN_CONCURRENCY = BulkheadConfig.MIN_ADAPTIVE_CONCURRENT_CALLS;
    // prevent uncontrolled growth.
    private static final int MAX_CONCURRENCY = BulkheadConfig.MAX_ADAPTIVE_CONCURRENT_CALLS;

    // Probing variables:
    // sets the reference concurrency limit
    private int probeBaseLimit;
    // sets the reference O value
    private double probeBaseOperation;
    // sets the reference actual concurrency
    private double probeBaseConcurrency;
    // current decrease step
    private int probeStep;
    // current waiting window (holding to see if anything changed)
    private int finalProbeWindows;
    // proof that M can be updated upwards
    private boolean baselineEvidence;
    // Op Sum for all waiting windows
    private double baselineOperationSum;
    // current cooldownWindows left
    private int cooldownWindows;
    // sets the timestamp for begin of the probing
    // requests that got into the system before this time won't be considered
    private long samplesAfter = System.nanoTime();

    /**
     * Creates a bulkhead using a configuration supplied
     *
     * @param name           the name of this bulkhead
     * @param bulkheadConfig custom bulkhead configuration
     */
    public SemaphoreBulkhead(String name, @Nullable BulkheadConfig bulkheadConfig) {
        this(name, bulkheadConfig, emptyMap());
    }

    /**
     * Creates a bulkhead using a configuration supplied
     *
     * @param name           the name of this bulkhead
     * @param bulkheadConfig custom bulkhead configuration
     * @param tags           the tags to add to the Bulkhead
     */
    public SemaphoreBulkhead(String name, @Nullable BulkheadConfig bulkheadConfig,
                             Map<String, String> tags) {
        super();
        this.name = name;
        this.config = requireNonNull(bulkheadConfig, CONFIG_MUST_NOT_BE_NULL);
        this.tags = requireNonNull(tags, TAGS_MUST_NOTE_BE_NULL);
        // init semaphore
        this.semaphore = new ExtendedSemaphore(config.getMaxConcurrentCalls(), config.isFairCallHandlingEnabled());

        this.metrics = new BulkheadMetrics();
        this.eventProcessor = new BulkheadEventProcessor();
    }

    /**
     * Creates a bulkhead with a default config.
     *
     * @param name the name of this bulkhead
     */
    public SemaphoreBulkhead(String name) {
        this(name, BulkheadConfig.ofDefaults(), emptyMap());
    }

    /**
     * Create a bulkhead using a configuration supplier
     *
     * @param name           the name of this bulkhead
     * @param configSupplier BulkheadConfig supplier
     */
    public SemaphoreBulkhead(String name, Supplier<BulkheadConfig> configSupplier) {
        this(name, configSupplier.get(), emptyMap());
    }

    /**
     * Create a bulkhead using a configuration supplier
     *
     * @param name           the name of this bulkhead
     * @param configSupplier BulkheadConfig supplier
     * @param tags           tags to add to the Bulkhead
     */
    public SemaphoreBulkhead(String name, Supplier<BulkheadConfig> configSupplier,
                             Map<String, String> tags) {
        this(name, configSupplier.get(), tags);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void changeConfig(final BulkheadConfig newConfig) {
        requireNonNull(newConfig, CONFIG_MUST_NOT_BE_NULL);
        lock.lock();
        try {
            applyConfigLocked(newConfig);
            clearProbe();
            cooldownWindows = 0;
            samplesAfter = System.nanoTime();
            metrics.resetAll();
        } finally {
            lock.unlock();
        }
        grantPendingPermissions();
    }

    private void applyConfigLocked(BulkheadConfig newConfig) {
        int delta = newConfig.getMaxConcurrentCalls() - config.getMaxConcurrentCalls();
        if (delta < 0) {
            if (config.isAdaptiveEnabled() || newConfig.isAdaptiveEnabled()) {
                semaphore.reducePermits(-delta);
            } else {
                semaphore.acquireUninterruptibly(-delta);
            }
        } else if (delta > 0) {
            semaphore.release(delta);
        }
        config = newConfig;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public boolean tryAcquirePermission() {
        boolean callPermitted = tryEnterBulkhead();
        if (!callPermitted && !Thread.currentThread().isInterrupted()) {
            recordRejection();
        }

        publishBulkheadEvent(
                () -> callPermitted ? new BulkheadOnCallPermittedEvent(name)
                        : new BulkheadOnCallRejectedEvent(name)
        );

        return callPermitted;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void acquirePermission() {
        boolean permitted = tryAcquirePermission();
        if (permitted) {
            return;
        }
        if (Thread.currentThread().isInterrupted()) {
            throw new AcquirePermissionCancelledException();
        }
        throw BulkheadFullException.createBulkheadFullException(this);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public CompletableFuture<Void> acquirePermissionAsync() {
        if (pendingPermissions.isEmpty() && semaphore.tryAcquire()) {
            publishBulkheadEvent(() -> new BulkheadOnCallPermittedEvent(name));
            return CompletableFuture.completedFuture(null);
        }
        Duration maxWaitDuration = config.getMaxWaitDuration();
        if (maxWaitDuration.isZero()) {
            recordRejection();
            publishBulkheadEvent(() -> new BulkheadOnCallRejectedEvent(name));
            return CompletableFuture
                    .failedFuture(BulkheadFullException.createBulkheadFullException(this));
        }
        PendingPermission permission = new PendingPermission();
        ScheduledFuture<?> timeoutTask;
        try {
            timeoutTask = SchedulerFactory.getInstance().getScheduler().schedule(() -> {
                if (permission.tryExpire()) {
                    permission.completeExceptionally(
                            BulkheadFullException.createBulkheadFullException(this));
                }
            }, toNanosSaturated(maxWaitDuration), TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException e) {
            // The scheduler was shut down concurrently. Fail before queueing the request, otherwise
            // a request nobody holds would be granted a permit later and leak it.
            return CompletableFuture.failedFuture(e);
        }
        pendingPermissions.offer(permission);
        permission.whenComplete((result, throwable) -> {
            timeoutTask.cancel(false);
            if (throwable != null) {
                pendingPermissions.remove(permission);
                // A cancelled request was withdrawn by the caller, the Bulkhead did not reject it
                if (!(throwable instanceof CancellationException)) {
                    recordRejection();
                    publishBulkheadEvent(() -> new BulkheadOnCallRejectedEvent(name));
                }
            }
        });
        grantPendingPermissions();
        return permission;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void releasePermission() {
        semaphore.release();
        grantPendingPermissions();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void onComplete() {
        semaphore.release();
        publishBulkheadEvent(() -> new BulkheadOnCallFinishedEvent(name));
        grantPendingPermissions();
    }

    @Override
    public boolean isLatencyMeasurementEnabled() {
        return config.isAdaptiveEnabled();
    }

    @Override
    public void onComplete(long t0, long t1) {
        long t2 = System.nanoTime();
        BulkheadConfig observedConfig = config;
        if (!observedConfig.isAdaptiveEnabled()) {
            onComplete();
            return;
        }

        int inFlight = observedConfig.getMaxConcurrentCalls() - semaphore.availablePermits();
        boolean queued = semaphore.hasQueuedThreads() || !pendingPermissions.isEmpty(); // ?
        onComplete();

        boolean adjusted = false;
        lock.lock();  // lock should protect only the most important parts of the code to make it faster
        try {
            // between defining observedConfig and this check another thread could modify the cur config
            if (config == observedConfig && t0 - samplesAfter >= 0) {
                // request completed - record the latency
                LatencySnapshot snapshot = metrics.recordLatency(
                        t1 - t0, t2 - t1, Math.max(0, inFlight), queued);
                if (snapshot != null) {
                    evaluateLatencies(snapshot);
                    adjusted = config != observedConfig;
                }
            }
        } finally {
            lock.unlock();
        }
        if (adjusted) { // what's this for?
            grantPendingPermissions(); // if we increased the limit, we can grant some permissions immediately
        }
    }

    private void recordRejection() {
        if (config.isAdaptiveEnabled()) {
            metrics.rejectedRequests.incrementAndGet();
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public String getName() {
        return this.name;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public BulkheadConfig getBulkheadConfig() {
        return config;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Metrics getMetrics() {
        return metrics;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Map<String, String> getTags() {
        return tags;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public EventPublisher getEventPublisher() {
        return eventProcessor;
    }

    @Override
    public String toString() {
        return String.format("Bulkhead '%s'", this.name);
    }

    /**
     * @return true if caller was able to wait for permission without {@link Thread#interrupt}
     */
    boolean tryEnterBulkhead() {
        long timeout = config.getMaxWaitDuration().toMillis();

        try {
            return semaphore.tryAcquire(timeout, TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * Grants queued permission requests in FIFO order as long as permits are available.
     * Permission requests which already expired or were cancelled are skipped and their permit
     * is returned.
     * <p>
     * The {@link BulkheadOnCallPermittedEvent} is published after the request won the handoff
     * but before its future is completed, because completing the future runs its dependent
     * actions on the granting thread and such an action may already finish the call. An action
     * may also release its permission and trigger the next grant, so re-entrant and concurrent
     * calls are folded into the already running grant loop instead of recursing. A failing event
     * consumer never leaves the loop early, otherwise the drain could get stuck; its exception is
     * rethrown once the drain is complete.
     */
    private void grantPendingPermissions() {
        if (grantsInProgress.getAndIncrement() != 0) {
            return;
        }
        RuntimeException consumerFailure = null;
        int missed = 1;
        do {
            while (!pendingPermissions.isEmpty() && semaphore.tryAcquire()) {
                PendingPermission permission = pendingPermissions.poll();
                if (permission == null || !permission.tryGrant()) {
                    semaphore.release();
                    continue;
                }
                try {
                    publishBulkheadEvent(() -> new BulkheadOnCallPermittedEvent(name));
                } catch (RuntimeException e) {
                    if (consumerFailure == null) {
                        consumerFailure = e;
                    } else {
                        consumerFailure.addSuppressed(e);
                    }
                } finally {
                    permission.complete(null);
                }
            }
            missed = grantsInProgress.addAndGet(-missed);
        } while (missed != 0);
        if (consumerFailure != null) {
            throw consumerFailure;
        }
    }

    private static long toNanosSaturated(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }

    private void evaluateLatencies(LatencySnapshot snapshot) {
        if (probeBaseLimit != 0) {
            evaluateProbe(snapshot);
            return;
        }
        if (cooldownWindows > 0) {
            cooldownWindows--;
            return;
        }
        if (snapshot.O() <= snapshot.M() * (1 + LATENCY_TOLERANCE)) {
            // it tells whether there was demand for additional concurrency, i.e. whether there were reqs waiting for permission in the queue
            // -> if O is healthy and no requests are waiting we just hold
            if (snapshot.admissionPressure()) { // what is it?
                increaseLimit();
            }
        } else {
            startProbe(snapshot);
        }
    }

    private void startProbe(LatencySnapshot snapshot) {
        probeBaseLimit = config.getMaxConcurrentCalls();
        probeBaseOperation = snapshot.O();
        // sets the base for the actual concurrency which can be lower than the limit set
        probeBaseConcurrency = snapshot.actualConcurrency();
        probeStep = 0;
        finalProbeWindows = 0;
        // tells if M can be updated
        baselineEvidence = true;
        baselineOperationSum = 0;
        decreaseLimit();
    }

    private void evaluateProbe(LatencySnapshot snapshot) {
        double operation = snapshot.O();
        double actual = snapshot.actualConcurrency();
        // tells if the actual concurrency dropped significantly enough
        boolean lowerConcurrency = actual <= probeBaseConcurrency * (1 - MIN_PROBE_CONCURRENCY_DROP);
        boolean improved = operation <= probeBaseOperation * (1 - PROBE_IMPROVEMENT);
        boolean healthy = operation <= snapshot.M() * (1 + LATENCY_TOLERANCE);

        if (healthy || (lowerConcurrency && improved)) {
            clearProbe();
            if (!healthy) {
                startProbe(snapshot);
            }
            return;
        }

        if (decreaseLimit()) {
            return;
        }

        boolean stable = Math.abs(operation - probeBaseOperation)
                <= probeBaseOperation * PROBE_IMPROVEMENT;
        boolean substantialReduction = actual <= probeBaseConcurrency * (1 - BASELINE_CONCURRENCY_DROP);
        // acural tells how many concurrencies are used for reqs ->
        // if less reqs than min concurrencies -> true
        boolean alreadyAtMinimum = probeBaseLimit == MIN_CONCURRENCY && actual <= MIN_CONCURRENCY;
        baselineEvidence &= stable && (substantialReduction || alreadyAtMinimum);
        baselineOperationSum += operation;
        if (++finalProbeWindows < BASELINE_WINDOWS) {
            return;
        }

        if (baselineEvidence) {
            // min for the observed latency
            metrics.updateMinimum(baselineOperationSum / finalProbeWindows);
        }
        rollback();
    }

    private void clearProbe() {
        probeBaseLimit = 0;
        probeBaseOperation = 0;
        probeBaseConcurrency = 0;
        probeStep = 0;
        finalProbeWindows = 0;
        baselineEvidence = false;
        baselineOperationSum = 0;
    }

    private void rollback() {
        int target = probeBaseLimit;
        clearProbe();
        adjustLimit(target);
        cooldownWindows = COOLDOWN_WINDOWS;
    }

    private void increaseLimit() {
        int current = config.getMaxConcurrentCalls();
        if (current < MAX_CONCURRENCY) {
            adjustLimit(current + 1);
        }
    }

    private boolean decreaseLimit() {
        while (probeStep < PROBE_REDUCTIONS.length) {
            int reduction = PROBE_REDUCTIONS[probeStep++];
            int target = Math.max(MIN_CONCURRENCY,
                    (int) ((long) probeBaseLimit * (100 - reduction) / 100));
            if (target < config.getMaxConcurrentCalls()) {
                adjustLimit(target);
                return true;
            }
        }
        return false;
    }

    private void adjustLimit(int newLimit) {
        if (newLimit == config.getMaxConcurrentCalls()) {
            return;
        }
        BulkheadConfig newConfig = BulkheadConfig.from(config)
                .maxConcurrentCalls(newLimit)
                .build();
        applyConfigLocked(newConfig);
        samplesAfter = System.nanoTime();
        metrics.resetCurrentWindow();
    }

    /**
     * A queued permission request. Leaving the pending state is the handoff between granting,
     * expiring and cancelling: only the winner completes the future. This lets the grant publish
     * its event before the request's dependent actions run, and a lost race can never leak a
     * permit.
     */
    private static final class PendingPermission extends CompletableFuture<Void> {

        private static final int PENDING = 0;
        private static final int GRANTED = 1;
        private static final int EXPIRED = 2;
        private static final int CANCELLED = 3;

        private final AtomicInteger state = new AtomicInteger(PENDING);

        boolean tryGrant() {
            return state.compareAndSet(PENDING, GRANTED);
        }

        boolean tryExpire() {
            return state.compareAndSet(PENDING, EXPIRED);
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            if (state.compareAndSet(PENDING, CANCELLED)) {
                return super.cancel(mayInterruptIfRunning);
            }
            return isCancelled();
        }
    }

    private void publishBulkheadEvent(Supplier<BulkheadEvent> eventSupplier) {
        if (eventProcessor.hasConsumers()) {
            eventProcessor.consumeEvent(eventSupplier.get());
        }
    }

    private class BulkheadEventProcessor extends EventProcessor<BulkheadEvent> implements
            EventPublisher, EventConsumer<BulkheadEvent> {

        @Override
        public EventPublisher onCallPermitted(
                EventConsumer<BulkheadOnCallPermittedEvent> onCallPermittedEventConsumer) {
            registerConsumer(BulkheadOnCallPermittedEvent.class.getName(),
                    onCallPermittedEventConsumer);
            return this;
        }

        @Override
        public EventPublisher onCallRejected(
                EventConsumer<BulkheadOnCallRejectedEvent> onCallRejectedEventConsumer) {
            registerConsumer(BulkheadOnCallRejectedEvent.class.getName(),
                    onCallRejectedEventConsumer);
            return this;
        }

        @Override
        public EventPublisher onCallFinished(
                EventConsumer<BulkheadOnCallFinishedEvent> onCallFinishedEventConsumer) {
            registerConsumer(BulkheadOnCallFinishedEvent.class.getName(),
                    onCallFinishedEventConsumer);
            return this;
        }

        @Override
        public void consumeEvent(BulkheadEvent event) {
            super.processEvent(event);
        }
    }

    // final class cannot be extended
    private final class BulkheadMetrics implements Metrics {
        private static final long CURRENT_WINDOW = TimeUnit.SECONDS.toNanos(1);
        private static final long HISTORICAL_WINDOW = TimeUnit.SECONDS.toNanos(30);
        private static final int MIN_SAMPLES = 20;
        private final Deque<LatencyWindow> history = new ArrayDeque<>();
        private long windowStart;
        private long requestCount = 0;
        private long permissionSum = 0; // sum for permission waiting times among requests
        private long operationSum = 0; // sum for operational latencies among requests
        private long concurrencySum = 0;
        private int peakConcurrency = 0;
        private boolean queuedDemand;
        private final AtomicLong rejectedRequests = new AtomicLong();
        private long historicalSum = 0;
        private long historicalCount = 0;
        private long minimum = Long.MAX_VALUE;
        private volatile LatencySnapshot latest;

        private BulkheadMetrics() {
        }

        // this method records permission and operation latencies for one single request

        // if conditions for starting a new current window are satisfied
        // calculate the five main latencies and proceed with the next request
        private synchronized LatencySnapshot recordLatency(long permission, long operation,
                                                           int inFlight, boolean queued) {
            long now = System.nanoTime();

            if (requestCount == 0) {
                windowStart = now;
            }

            requestCount++;
            permissionSum += permission;
            operationSum += operation;
            concurrencySum += inFlight;
            peakConcurrency = Math.max(peakConcurrency, inFlight);
            queuedDemand |= queued;

            if (now - windowStart >= CURRENT_WINDOW
                    && requestCount >= MIN_SAMPLES) {
                return calculateLatencies(now);
            }
            return null;
        }

        // this method calculates the hist latency
        // and the current latency snapshot
        private LatencySnapshot calculateLatencies(long now) {
            // Remove outdated historical windows
            while (!history.isEmpty() && now - history.peekFirst().endTime() > HISTORICAL_WINDOW) {
                historicalCount -= history.peekFirst().count;
                historicalSum -= history.peekFirst().totalLatency;
                history.removeFirst();
            }

            double H = historicalCount == 0 ? Double.NaN : (double) historicalSum / historicalCount;

            // Calculate current latencies
            double P = (double) permissionSum / requestCount;
            double O = (double) operationSum / requestCount;
            double C = P + O;
            // update the min with the avg of the current window
            minimum = Math.min(minimum, Math.max(1L, Math.round(O))); // so we update min also here, but with O?
            double actualConcurrency = (double) concurrencySum / requestCount;
            long rejected = rejectedRequests.getAndSet(0);
            // if the current concurrency reached the set limit
            // or any request wasn't permitted
            // or any is waiting
            // or the avg perm time is too long
            // increase the limits
            boolean admissionPressure = peakConcurrency >= config.getMaxConcurrentCalls()
                    || rejected > 0 || queuedDemand || P >= Math.max(1_000_000.0, O * 0.10);

            // Publish a consistent snapshot
            latest = new LatencySnapshot(minimum, H, C, P, O,
                    actualConcurrency, peakConcurrency, rejected, admissionPressure);

            // Move the current window into history
            history.addLast(new LatencyWindow(
                    now, requestCount, permissionSum + operationSum
            ));
            historicalCount += requestCount;
            historicalSum += permissionSum + operationSum;

            // Reset current measurements
            clearCurrentSamples();
            return latest;
        }

        private void clearCurrentSamples() {
            requestCount = 0;
            permissionSum = 0;
            operationSum = 0;
            concurrencySum = 0;
            peakConcurrency = 0;
            queuedDemand = false;
        }

        private synchronized void resetCurrentWindow() {
            clearCurrentSamples();
            rejectedRequests.set(0);
        }

        private synchronized void resetAll() {
            resetCurrentWindow();
            history.clear();
            historicalSum = 0;
            historicalCount = 0;
            minimum = Long.MAX_VALUE;
            latest = null;
        }

        private synchronized void updateMinimum(double operation) {
            minimum = Math.max(1L, Math.round(operation));
            if (latest != null) {
                latest = new LatencySnapshot(minimum, latest.H(), latest.C(), latest.P(),
                        latest.O(), latest.actualConcurrency(), latest.peakConcurrency(),
                        latest.rejectedRequests(), latest.admissionPressure());
            }
        }

        @Override
        public int getAvailableConcurrentCalls() {
            return Math.max(0, semaphore.availablePermits());
        }

        @Override
        public int getMaxAllowedConcurrentCalls() {
            return config.getMaxConcurrentCalls();
        }
    }

    private static final class ExtendedSemaphore extends Semaphore {
        ExtendedSemaphore(int permits, boolean fair) {
            super(permits, fair);
        }

        @Override
        protected void reducePermits(int reduction) {
            super.reducePermits(reduction);
        }
    }
}

