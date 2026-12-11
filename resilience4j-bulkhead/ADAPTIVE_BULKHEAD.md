# Adaptive Bulkhead for Resilience4j

Hey, it is the adaptive concurrency-limiting extension for 
[Resilience4j](https://github.com/resilience4j/resilience4j)!

## Motivation

While looking through open-source issues on GitHub, I came across 
[Issue #201](https://github.com/resilience4j/resilience4j/issues/201) 
and found the problem pretty interesting.

The proposed solution was based on 
[AIMD](https://en.wikipedia.org/wiki/Additive_increase/multiplicative_decrease), 
and I saw room for improvement: if requests themselves start taking longer to process, 
repeatedly reducing concurrency won't make them faster. 
Instead, it can lead to underutilized resources and lower throughput.

I therefore decided to enhance AIMD with latency measurements inspired by 
[Vegas and Gradient2](https://github.com/Netflix/concurrency-limits), 
progressive probing and rollback.

## Algorithm

My approach uses **M** (the operation latency reference), 
**O** (the current average operation latency), 
actual concurrency and admission pressure. 
Both M and O exclude the time spent waiting for a bulkhead permit.

- When O is within 20% of M, increase the limit by one if there is demand 
for additional concurrency.
- When O exceeds that tolerance, probe progressively lower limits: 
**−10%, −20%, −40%**, relative to the saved limit (e.g. 100 → 90 → 80 → 60).
- Keep a successful reduction if latency becomes healthy, 
or start a new probe from the improved limit if both O and actual concurrency 
drop by at least 10% but latency remains high.
- If none of the reductions helps, roll back to the saved limit after 
two observation windows at the final probe limit. Update M upwards only when O 
remains stable and actual concurrency has fallen sufficiently 
(or the probe started at the minimum limit).

A five-window cooldown follows rollback. M can also decrease when a lower window-average O is observed. Each measurement window requires at least one second and 20 completed requests.

## Architecture

I kept the logic within the existing Resilience4j architecture: 
`Bulkhead` collects timestamps, `BulkheadMetrics` aggregates measurements, 
`SemaphoreBulkhead` controls the limit, and `BulkheadConfig` enables adaptive mode. 
`ExtendedSemaphore` exposes `reducePermits()` to allow non-blocking reductions without 
interrupting running operations.

The controller is event-driven, with serialized decisions and no additional monitoring thread. 
The synchronous implementation has a separate 
[38-test suite](src%2Ftest%2Fjava%2Fio%2Fgithub%2Fresilience4j%2Fbulkhead%2Finternal%2FAdaptiveSemaphoreBulkheadTest.java).

## Benchmark results

I compared the implementation against a fixed-concurrency bulkhead (25 permits) and a demand-aware AIMD reference inspired by Issue #201, where settings are adjustable.

| Scenario | Fixed (25) | Demand-aware AIMD | Enhanced AIMD |
| --- | ---: | ---: | ---: |
| Demand growth | 782 | 1,284 | 1,141 |
| Resource congestion | 401 | 414 | 421 |
| Intrinsic slowdown | 390 | 120 | **848** |

*Successful requests per second, averaged over two repetitions of the middle phase of each scenario.*

The most interesting result for me was intrinsic slowdown: when the simulated operation time tripled, enhanced AIMD achieved **7.07× the throughput of the AIMD reference**, reducing rejections from 88.0% to 15.2%.

![intrinsic-slowdown.png](..%2Fbenchmarks%2Fadaptive-bulkhead%2Fplots%2Fintrinsic-slowdown.png)

Other categories showed a slightly better or near the same results, leaving room for further improvements in these areas.

[All benchmark graphs, raw results and reproduction instructions](..%2Fbenchmarks%2Fadaptive-bulkhead%2FREADME.md).

## Usage

Adaptive mode is opt-in and currently supports synchronous decorated operations. The initial limit can adapt within 1–100 permits.

```java
BulkheadConfig config = BulkheadConfig.custom()
    .maxConcurrentCalls(25)
    .adaptiveEnabled(true)
    .build();

Bulkhead bulkhead = Bulkhead.of("adaptive", config);
String result = bulkhead.executeSupplier(() -> "Hello!");
```

Thank you for your time, and feel free to try out the algorithm yourself! :)
