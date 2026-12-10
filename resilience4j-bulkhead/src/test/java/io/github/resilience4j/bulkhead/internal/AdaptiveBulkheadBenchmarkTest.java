package io.github.resilience4j.bulkhead.internal;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.io.BufferedWriter;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

@EnabledIfEnvironmentVariable(named = "RUN_ADAPTIVE_BENCHMARK", matches = "true")
class AdaptiveBulkheadBenchmarkTest {

    private static final long SECOND = TimeUnit.SECONDS.toNanos(1);
    private static final int INITIAL_LIMIT = 25;
    private static final int MIN_SAMPLES = 20;
    private static final double TOLERANCE = 0.20;
    private static final double DECREASE_FACTOR = 0.75;

    private enum Mode {
        FIXED, AIMD_DEMAND_AWARE, ENHANCED;

        boolean adaptive() {
            return this != FIXED;
        }
    }

    private record Phase(String name, int rate, int operationMillis, int capacity) {}
    private record Scenario(String name, List<Phase> phases) {}
    private record Observation(boolean accepted, long total, long operation, long admission,
                               long scheduling, long dispatchDelay) {}

    private static final class Bucket {
        final ConcurrentLinkedQueue<Observation> observations = new ConcurrentLinkedQueue<>();
        int limitStart;
        int limitEnd;
        double referenceStart = Double.NaN;
        double referenceEnd = Double.NaN;
        double controllerConcurrencyEnd = Double.NaN;
        int minLimit = Integer.MAX_VALUE;
        int maxLimit;
        long samples;
        long limitSum;
        long activeSum;
        double utilizationSum;
        int observedChanges;
        int previousLimit;

        void sample(int limit, int active) {
            if (samples > 0 && limit != previousLimit) {
                observedChanges++;
            }
            previousLimit = limit;
            samples++;
            limitSum += limit;
            activeSum += active;
            utilizationSum += (double) active / limit;
            minLimit = Math.min(minLimit, limit);
            maxLimit = Math.max(maxLimit, limit);
        }
    }

    private static final class BenchmarkAimd extends SemaphoreBulkhead {
        private final Semaphore permits;
        private final AtomicLong rejected = new AtomicLong();
        private long samplesAfter = System.nanoTime();
        private long windowStart;
        private long count;
        private double sum;
        private double permissionSum;
        private long concurrencySum;
        private int peakConcurrency;
        private boolean queuedDemand;
        private volatile double reference = Double.NaN;
        private volatile double actualConcurrency = Double.NaN;

        BenchmarkAimd(BulkheadConfig config) throws ReflectiveOperationException {
            super("benchmark-aimd", config);
            this.permits = (Semaphore) accessibleField(SemaphoreBulkhead.class, "semaphore").get(this);
        }

        @Override
        public boolean tryAcquirePermission() {
            boolean granted = super.tryAcquirePermission();
            if (!granted && !Thread.currentThread().isInterrupted()) {
                rejected.incrementAndGet();
            }
            return granted;
        }

        @Override
        public void onComplete(long t0, long t1) {
            long t2 = System.nanoTime();
            BulkheadConfig observed = getBulkheadConfig();
            int inFlight = Math.max(0, observed.getMaxConcurrentCalls() - permits.availablePermits());
            boolean queued = permits.hasQueuedThreads();
            super.onComplete();
            observe(observed, t0, t1 - t0, t2 - t1, inFlight, queued);
        }

        private synchronized void observe(BulkheadConfig observed, long arrival, long permission,
                                          long operation, int inFlight, boolean queued) {
            if (getBulkheadConfig() != observed || arrival - samplesAfter < 0) {
                return;
            }
            long now = System.nanoTime();
            if (count == 0) {
                windowStart = now;
            }
            count++;
            sum += operation;
            permissionSum += permission;
            concurrencySum += inFlight;
            peakConcurrency = Math.max(peakConcurrency, inFlight);
            queuedDemand |= queued;
            if (count < MIN_SAMPLES || now - windowStart < SECOND) {
                return;
            }
            double mean = sum / count;
            double meanPermission = permissionSum / count;
            actualConcurrency = (double) concurrencySum / count;
            double candidate = Math.max(1.0, Math.round(mean));
            if (Double.isNaN(reference) || candidate < reference) {
                reference = candidate;
            }
            long rejectedCount = rejected.getAndSet(0);
            int current = observed.getMaxConcurrentCalls();
            boolean pressure = peakConcurrency >= current || rejectedCount > 0 || queuedDemand
                    || meanPermission >= Math.max(1_000_000.0, mean * 0.10);
            int next = current;
            if (mean <= reference * (1 + TOLERANCE)) {
                if (pressure) {
                    next = Math.min(BulkheadConfig.MAX_ADAPTIVE_CONCURRENT_CALLS, current + 1);
                }
            } else {
                next = Math.max(BulkheadConfig.MIN_ADAPTIVE_CONCURRENT_CALLS,
                        (int) Math.floor(current * DECREASE_FACTOR));
            }
            if (next != current) {
                changeConfig(BulkheadConfig.from(observed).maxConcurrentCalls(next).build());
                samplesAfter = System.nanoTime();
                rejected.set(0);
            }
            count = 0;
            sum = 0;
            permissionSum = 0;
            concurrencySum = 0;
            peakConcurrency = 0;
            queuedDemand = false;
        }
    }

    private static Field accessibleField(Class<?> type, String name) throws ReflectiveOperationException {
        Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    private record ControllerSample(double reference, double actualConcurrency) {}

    private static final class ControllerMetrics {
        private final Bulkhead bulkhead;
        private final Object metrics;
        private final Field latest;
        private final Field minimum;
        private final Field concurrency;

        ControllerMetrics(Bulkhead bulkhead, Mode mode) throws ReflectiveOperationException {
            this.bulkhead = bulkhead;
            if (mode == Mode.ENHANCED) {
                metrics = bulkhead.getMetrics();
                latest = accessibleField(metrics.getClass(), "latest");
                minimum = accessibleField(latest.getType(), "M");
                concurrency = accessibleField(latest.getType(), "actualConcurrency");
            } else {
                metrics = null;
                latest = null;
                minimum = null;
                concurrency = null;
            }
        }

        ControllerSample sample() throws IllegalAccessException {
            if (bulkhead instanceof BenchmarkAimd aimd) {
                return new ControllerSample(aimd.reference, aimd.actualConcurrency);
            }
            Object snapshot = latest == null ? null : latest.get(metrics);
            if (snapshot == null) {
                return new ControllerSample(Double.NaN, Double.NaN);
            }
            return new ControllerSample(minimum.getLong(snapshot), concurrency.getDouble(snapshot));
        }
    }

    @Test
    void benchmark() throws Exception {
        int phaseSeconds = positiveEnv("ADAPTIVE_BENCHMARK_PHASE_SECONDS", 30);
        int warmupSeconds = nonNegativeEnv("ADAPTIVE_BENCHMARK_WARMUP_SECONDS", 5);
        int repeats = positiveEnv("ADAPTIVE_BENCHMARK_REPEATS", 2);
        int sloMillis = positiveEnv("ADAPTIVE_BENCHMARK_SLO_MS", 100);
        Path output = Path.of("build", "reports", "adaptive-bulkhead");
        Files.createDirectories(output);

        List<Scenario> scenarios = List.of(
                new Scenario("demand_growth", List.of(
                        new Phase("initial", 500, 20, 100),
                        new Phase("growth", 1600, 20, 100),
                        new Phase("recovery", 500, 20, 100))),
                new Scenario("congestion", List.of(
                        new Phase("initial", 1000, 20, 100),
                        new Phase("capacity_drop", 1000, 20, 12),
                        new Phase("recovery", 1000, 20, 100))),
                new Scenario("intrinsic_slowdown", List.of(
                        new Phase("initial", 1000, 20, 100),
                        new Phase("slowdown", 1000, 60, 100),
                        new Phase("recovery", 1000, 20, 100)))
        );

        String selectedScenario = System.getenv("ADAPTIVE_BENCHMARK_SCENARIO");
        if (selectedScenario != null) {
            scenarios = scenarios.stream().filter(s -> s.name().equals(selectedScenario)).toList();
            if (scenarios.isEmpty()) {
                throw new IllegalArgumentException("Unknown benchmark scenario: " + selectedScenario);
            }
        }
        long runs = (long) repeats * Mode.values().length * scenarios.size();
        long workloadSeconds = (long) repeats * Mode.values().length * phaseSeconds
                * scenarios.stream().mapToLong(scenario -> scenario.phases().size()).sum();
        System.out.printf(Locale.ROOT, "Benchmark: %d runs, %d s measured workload, %d s warm-up%n",
                runs, workloadSeconds, runs * warmupSeconds);
        Files.writeString(output.resolve("settings.txt"), String.format(Locale.ROOT,
                "java=%s%nprocessors=%d%nphase_seconds=%d%nwarmup_seconds=%d%nrepeats=%d%n"
                        + "initial_limit=%d%nfixed_limit=25%nmodes=FIXED,AIMD_DEMAND_AWARE,ENHANCED%nmax_wait_ms=5%n"
                        + "aimd_demand_aware_reference=minimum_window_mean; demand_aware_increase%n"
                        + "aimd_scope=simplified_Issue_201_inspired; no_periodic_reconfiguration_or_dynamic_wait%n"
                        + "fixed_scope=modified_semaphore_bulkhead_with_adaptation_disabled%n"
                        + "window_seconds=1%nmin_samples=%d%n"
                        + "aimd_increase=1%naimd_decrease_factor=%.2f%nlatency_tolerance=%.2f%n"
                        + "slo_ms=%d%nscenarios=%s%n",
                System.getProperty("java.version"), Runtime.getRuntime().availableProcessors(),
                phaseSeconds, warmupSeconds, repeats, INITIAL_LIMIT, MIN_SAMPLES,
                DECREASE_FACTOR, TOLERANCE, sloMillis, scenarios));

        try (BufferedWriter summary = Files.newBufferedWriter(output.resolve("summary.csv"));
             BufferedWriter timeline = Files.newBufferedWriter(output.resolve("timeline.csv"))) {
            String metrics = "offered,successful,rejected,success_pct,rejection_pct,cohort_success_per_sec,"
                    + "completed_per_sec,p50_total_ms,p95_total_ms,p99_total_ms,"
                    + "mean_operation_ms,mean_admission_ms,p99_rejected_total_ms,"
                    + "p99_scheduler_ms,max_scheduler_ms,p99_dispatch_ms,scheduler_over_5ms_pct,"
                    + "limit_start,limit_end,limit_min_sampled,limit_max_sampled,mean_limit_sampled,"
                    + "mean_active_operations_sampled,mean_utilization_pct,observed_limit_changes,"
                    + "reference_start_ms,reference_end_ms,controller_actual_concurrency_end,"
                    + "slo_successful,slo_success_pct_of_offered,slo_goodput_per_sec";
            summary.write("repeat,scenario,mode,phase,duration_s," + metrics + "\n");
            timeline.write("repeat,scenario,mode,phase,second," + metrics + "\n");
            for (int repeat = 1; repeat <= repeats; repeat++) {
                for (Scenario scenario : scenarios) {
                    List<Mode> order = new ArrayList<>(Arrays.asList(Mode.values()));
                    Collections.shuffle(order, new Random(2026L + repeat * 31L + scenario.name().hashCode()));
                    for (Mode mode : order) {
                        System.out.printf(Locale.ROOT, "Repeat %d/%d: %s / %s%n",
                                repeat, repeats, scenario.name(), mode);
                        if (warmupSeconds > 0) {
                            run(new Scenario("warmup", List.of(scenario.phases().getFirst())),
                                    mode, repeat, warmupSeconds, sloMillis, null, null);
                        }
                        run(scenario, mode, repeat, phaseSeconds, sloMillis, summary, timeline);
                        summary.flush();
                        timeline.flush();
                    }
                }
            }
        }
        System.out.println("Benchmark CSV files: " + output.toAbsolutePath());
    }

    private static int positiveEnv(String name, int fallback) {
        String value = System.getenv(name);
        int result = value == null ? fallback : Integer.parseInt(value);
        if (result <= 0) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return result;
    }

    private static int nonNegativeEnv(String name, int fallback) {
        String value = System.getenv(name);
        int result = value == null ? fallback : Integer.parseInt(value);
        if (result < 0) {
            throw new IllegalArgumentException(name + " must be non-negative");
        }
        return result;
    }

    private static Bulkhead create(Mode mode) throws ReflectiveOperationException {
        BulkheadConfig config = BulkheadConfig.custom()
                .maxConcurrentCalls(INITIAL_LIMIT)
                .maxWaitDuration(Duration.ofMillis(5))
                .adaptiveEnabled(mode.adaptive())
                .build();
        return mode == Mode.AIMD_DEMAND_AWARE
                ? new BenchmarkAimd(config)
                : Bulkhead.of("benchmark-" + mode, config);
    }

    private static void run(Scenario scenario, Mode mode, int repeat, int phaseSeconds, int sloMillis,
                            BufferedWriter summary, BufferedWriter timeline) throws Exception {
        Bulkhead bulkhead = create(mode);
        ControllerMetrics controller = new ControllerMetrics(bulkhead, mode);
        int seconds = Math.multiplyExact(scenario.phases().size(), phaseSeconds);
        Bucket[] buckets = new Bucket[seconds];
        Arrays.setAll(buckets, i -> new Bucket());
        AtomicInteger active = new AtomicInteger();
        AtomicIntegerArray completions = new AtomicIntegerArray(seconds + 1);
        List<Future<?>> futures = new ArrayList<>();

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            long start = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(100);
            for (int second = 0; second < seconds; second++) {
                Phase phase = scenario.phases().get(second / phaseSeconds);
                Bucket bucket = buckets[second];
                long secondStart = start + second * SECOND;
                waitUntil(secondStart);
                bucket.limitStart = bulkhead.getMetrics().getMaxAllowedConcurrentCalls();
                bucket.referenceStart = controller.sample().reference();
                bucket.sample(bucket.limitStart, active.get());
                for (int request = 0; request < phase.rate(); request++) {
                    long due = secondStart + request * SECOND / phase.rate();
                    waitUntil(due);
                    int jitter = request % 3;
                    bucket.sample(bulkhead.getMetrics().getMaxAllowedConcurrentCalls(), active.get());
                    long dispatchDelay = Math.max(0, System.nanoTime() - due);
                    futures.add(executor.submit(() -> execute(bulkhead, phase, due, start,
                            jitter, dispatchDelay, active, completions, bucket)));
                }
                waitUntil(secondStart + SECOND);
                bucket.limitEnd = bulkhead.getMetrics().getMaxAllowedConcurrentCalls();
                ControllerSample end = controller.sample();
                bucket.referenceEnd = end.reference();
                bucket.controllerConcurrencyEnd = end.actualConcurrency();
                bucket.sample(bucket.limitEnd, active.get());
            }
            for (Future<?> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }
        }

        if (active.get() != 0 || bulkhead.getMetrics().getAvailableConcurrentCalls()
                != bulkhead.getMetrics().getMaxAllowedConcurrentCalls()) {
            throw new AssertionError("Permit accounting mismatch: " + scenario.name() + "/" + mode);
        }
        if (summary == null || timeline == null) {
            return;
        }
        long delayed = 0;
        long offeredTotal = 0;
        for (int i = 0; i < seconds; i++) {
            Phase phase = scenario.phases().get(i / phaseSeconds);
            Bucket bucket = buckets[i];
            if (bucket.observations.size() != phase.rate()) {
                throw new AssertionError("Missing observations in second " + i);
            }
            offeredTotal += bucket.observations.size();
            delayed += bucket.observations.stream().filter(o -> o.scheduling() > 5_000_000L).count();
            String prefix = repeat + "," + scenario.name() + "," + mode + "," + phase.name() + ",";
            timeline.write(prefix + i + "," + stats(new ArrayList<>(bucket.observations),
                    1, completions.get(i), List.of(bucket), sloMillis) + "\n");
        }
        for (int p = 0; p < scenario.phases().size(); p++) {
            int first = p * phaseSeconds;
            int last = first + phaseSeconds - 1;
            List<Observation> observations = new ArrayList<>();
            long completed = 0;
            for (int i = first; i <= last; i++) {
                observations.addAll(buckets[i].observations);
                completed += completions.get(i);
            }
            String row = repeat + "," + scenario.name() + "," + mode + ","
                    + scenario.phases().get(p).name() + "," + phaseSeconds + ","
                    + stats(observations, phaseSeconds, completed,
                    Arrays.asList(buckets).subList(first, last + 1), sloMillis);
            summary.write(row + "\n");
            System.out.println(row);
        }
        if (delayed > offeredTotal * 0.01) {
            System.out.printf(Locale.ROOT, "WARNING: %.2f%% of %s/%s arrivals started >5 ms late; inspect scheduler metrics before comparing.%n",
                    100.0 * delayed / offeredTotal, scenario.name(), mode);
        }
        System.out.printf(Locale.ROOT, "Drain completions after last second (%s/%s): %d%n",
                scenario.name(), mode, completions.get(seconds));
    }

    private static void execute(Bulkhead bulkhead, Phase phase, long due, long start, int jitter, long dispatchDelay,
                                AtomicInteger active, AtomicIntegerArray completions, Bucket bucket) {
        long arrival = System.nanoTime();
        long scheduling = Math.max(0, arrival - due);
        long[] times = new long[2];
        try {
            bulkhead.executeSupplier(() -> {
                times[0] = System.nanoTime();
                int current = active.incrementAndGet();
                try {
                    long delayMillis = phase.operationMillis() + jitter
                            + 3L * Math.max(0, current - phase.capacity());
                    waitUntil(times[0] + TimeUnit.MILLISECONDS.toNanos(delayMillis));
                    return Boolean.TRUE;
                } finally {
                    times[1] = System.nanoTime();
                    active.decrementAndGet();
                }
            });
        } catch (BulkheadFullException rejected) {
            bucket.observations.add(new Observation(false, System.nanoTime() - due, 0, 0, scheduling, dispatchDelay));
            return;
        }
        long completed = System.nanoTime();
        int completionSecond = (int) Math.min(completions.length() - 1,
                Math.max(0, (completed - start) / SECOND));
        completions.incrementAndGet(completionSecond);
        bucket.observations.add(new Observation(true, completed - due, times[1] - times[0],
                times[0] - arrival, scheduling, dispatchDelay));
    }

    private static void waitUntil(long deadline) {
        long remaining;
        while ((remaining = deadline - System.nanoTime()) > 0) {
            if (Thread.currentThread().isInterrupted()) {
                throw new IllegalStateException("Benchmark interrupted");
            }
            LockSupport.parkNanos(remaining);
        }
    }

    private static String stats(List<Observation> observations, int seconds, long completed,
                                List<Bucket> buckets, int sloMillis) {
        long[] totals = observations.stream().filter(Observation::accepted)
                .mapToLong(Observation::total).sorted().toArray();
        long[] scheduling = observations.stream().mapToLong(Observation::scheduling).sorted().toArray();
        long[] dispatch = observations.stream().mapToLong(Observation::dispatchDelay).sorted().toArray();
        long[] rejectedTotals = observations.stream().filter(o -> !o.accepted())
                .mapToLong(Observation::total).sorted().toArray();
        long late = observations.stream().filter(o -> o.scheduling() > 5_000_000L).count();
        double meanOperation = observations.stream().filter(Observation::accepted)
                .mapToLong(Observation::operation).average().orElse(Double.NaN);
        double meanAdmission = observations.stream().filter(Observation::accepted)
                .mapToLong(Observation::admission).average().orElse(Double.NaN);
        int offered = observations.size();
        int successful = totals.length;
        long sloSuccessful = Arrays.stream(totals).filter(t -> t <= TimeUnit.MILLISECONDS.toNanos(sloMillis)).count();
        long samples = 0;
        long limitSum = 0;
        long activeSum = 0;
        double utilizationSum = 0;
        int minLimit = Integer.MAX_VALUE;
        int maxLimit = 0;
        int changes = 0;
        Integer previousLimit = null;
        for (Bucket bucket : buckets) {
            samples += bucket.samples;
            limitSum += bucket.limitSum;
            activeSum += bucket.activeSum;
            utilizationSum += bucket.utilizationSum;
            minLimit = Math.min(minLimit, bucket.minLimit);
            maxLimit = Math.max(maxLimit, bucket.maxLimit);
            changes += bucket.observedChanges;
            if (previousLimit != null && previousLimit != bucket.limitStart) {
                changes++;
            }
            previousLimit = bucket.limitEnd;
        }
        return String.format(Locale.ROOT,
                "%d,%d,%d,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,%.3f,"
                        + "%.3f,%.3f,%.3f,%.3f,%d,%d,%d,%d,%.3f,%.3f,%.3f,%d,"
                        + "%.3f,%.3f,%.3f,%d,%.3f,%.3f",
                offered, successful, offered - successful, 100.0 * successful / offered,
                100.0 * (offered - successful) / offered,
                (double) successful / seconds, (double) completed / seconds,
                percentileMillis(totals, 0.50), percentileMillis(totals, 0.95),
                percentileMillis(totals, 0.99), meanOperation / 1_000_000.0,
                meanAdmission / 1_000_000.0, percentileMillis(rejectedTotals, 0.99),
                percentileMillis(scheduling, 0.99), percentileMillis(scheduling, 1.0),
                percentileMillis(dispatch, 0.99), 100.0 * late / offered,
                buckets.getFirst().limitStart, buckets.getLast().limitEnd, minLimit, maxLimit,
                (double) limitSum / samples, (double) activeSum / samples,
                100.0 * utilizationSum / samples, changes,
                buckets.getFirst().referenceStart / 1_000_000.0,
                buckets.getLast().referenceEnd / 1_000_000.0,
                buckets.getLast().controllerConcurrencyEnd, sloSuccessful,
                100.0 * sloSuccessful / offered, (double) sloSuccessful / seconds);
    }

    private static double percentileMillis(long[] sorted, double percentile) {
        if (sorted.length == 0) {
            return Double.NaN;
        }
        int index = Math.max(0, (int) Math.ceil(percentile * sorted.length) - 1);
        return sorted[index] / 1_000_000.0;
    }
}
