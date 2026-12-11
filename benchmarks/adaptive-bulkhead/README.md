# Adaptive Bulkhead — Benchmarks

This folder contains the results of my *adaptive bulkhead implementation*
and everything needed to reproduce the graphs.

| File | Content |
| --- | --- |
| [settings.txt](settings.txt) | JDK, processor count and benchmark configuration |
| [summary.csv](summary.csv) | Results per scenario, phase and repetition |
| [timeline.csv](timeline.csv) | Per-second measurements |
| [plot_benchmarks.py](plot_benchmarks.py) | Graph generation script |
| [plots/](plots/) | Generated comparison graphs |

## Setup

Three controllers: fixed (25 permits), simplified demand-aware AIMD and enhanced AIMD. All use the same synthetic workloads, an initial limit of 25 and a maximum admission wait of 5 ms. The published run used JDK 21.0.13.1, 16 logical processors (reported by the JVM), 30-second phases, two repetitions, five seconds of warm-up per run and randomized controller order.

## Results

### Demand growth

Incoming demand: 500 → 1,600 → 500 requests/s.

![Demand growth](plots/demand-growth.png)

### Resource congestion

Simulated downstream capacity: 100 → 12 → 100.

![Resource congestion](plots/congestion.png)

### Intrinsic slowdown

Simulated base operation time: 20 → 60 → 20 ms, with unchanged downstream capacity.

![intrinsic-slowdown.png](plots%2Fintrinsic-slowdown.png)

Lines show the mean of two repetitions; bands show their observed range. Latency percentiles include successful requests only and should be read alongside throughput and rejection rates. Actual concurrency is sampled. Scheduler variability and the limited number of repetitions restrict the conclusions to these workloads.

## Reproduction

Use JDK 21 and run from the repository root in PowerShell:

```powershell
$env:RUN_ADAPTIVE_BENCHMARK="true"
.\gradlew.bat :resilience4j-bulkhead:test --tests "*AdaptiveBulkheadBenchmarkTest" --rerun-tasks
```

The default run takes approximately 25–30 minutes. Results are saved to `resilience4j-bulkhead/build/reports/adaptive-bulkhead/`.

To generate graphs from the new results:

```powershell
python -m pip install matplotlib pandas numpy
python benchmarks/adaptive-bulkhead/plot_benchmarks.py --data-dir resilience4j-bulkhead/build/reports/adaptive-bulkhead
```

The new graphs are saved in the output directory's `plots/` folder. To publish another run, replace the CSVs, settings and plots here together. To regenerate the published graphs, simply run `python benchmarks/adaptive-bulkhead/plot_benchmarks.py`.
