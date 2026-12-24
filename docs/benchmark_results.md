# Benchmark results

## Method
- **Tasks:** (1) K-Means training + cluster assignment (MLlib, iterative and CPU-heavy). (2) Aggregation KPIs (4 group-bys
  plus a window ranking; shuffle-heavy).
- **Configurations:** 1, 2, 4, 8 worker nodes.
  - Dataproc `clusters` mode: 1 = single-node cluster; 2/4/8 = standard clusters with `e2-standard-2` workers.
  - Fallback `executors` mode: `spark.executor.instances` = 1/2/4/8 on one cluster.
- **Repetitions:** each configuration runs 1 warm-up + 3 timed runs in the same Spark application. The input is cleaned
  and cached first, so cluster startup, job submission and input I/O are not measured.
- **Metrics:** average time T(n) ± std dev; speedup S(n) = T(1) / T(n); efficiency E(n) = S(n) / n.
- **Commands:** `make bench-data && make benchmark && make analyze RUN=gs://$BUCKET/benchmarks/<run_id> UPLOAD=gs://$BUCKET/benchmarks/summary.json`

## Dataproc results (cloud)

> **Pending:** run `make benchmark` on GCP and paste the table printed by `benchmark/analyze.py` here.
> The chart is written to `docs/benchmark_chart.png` and also appears on the app's `/benchmarks` page.

| Task | Nodes | Runs | Avg time (s) | Std (s) | Speedup | Efficiency |
|---|---:|---:|---:|---:|---:|---:|
| kmeans | 1 | 3 | | | 1.00x | 100% |
| kmeans | 2 | 3 | | | | |
| kmeans | 4 | 3 | | | | |
| kmeans | 8 | 3 | | | | |
| aggregate | 1 | 3 | | | 1.00x | 100% |
| aggregate | 2 | 3 | | | | |
| aggregate | 4 | 3 | | | | |
| aggregate | 8 | 3 | | | | |

## Local check (`make benchmark-local`, not a cloud result)
Same scripts with `local[n]` threads on a 12-core laptop, using a synthetic taxi-like CSV with 1.025M rows
(975k after cleaning). This run checks the benchmark and analysis pipeline end to end.

| Task | Threads | Runs | Avg time (s) | Std (s) | Speedup | Efficiency |
|---|---:|---:|---:|---:|---:|---:|
| aggregate | 1 | 3 | 1.82 | 0.10 | 1.00x | 100.0% |
| aggregate | 2 | 3 | 1.20 | 0.13 | 1.51x | 75.7% |
| aggregate | 4 | 3 | 1.30 | 0.25 | 1.40x | 35.0% |
| aggregate | 8 | 3 | 1.50 | 0.08 | 1.22x | 15.2% |
| kmeans | 1 | 3 | 16.81 | 0.29 | 1.00x | 100.0% |
| kmeans | 2 | 3 | 8.72 | 0.10 | 1.93x | 96.4% |
| kmeans | 4 | 3 | 6.64 | 0.16 | 2.53x | 63.3% |
| kmeans | 8 | 3 | 6.99 | 0.18 | 2.41x | 30.1% |

![benchmark chart](benchmark_chart.png)

**Observations (local):**
- K-Means scales almost linearly from 1 to 2 threads (efficiency 96%) and flattens after 4.
- The cached input has only 8 partitions, so more than 8 cores can't be used.
- Per-iteration driver synchronisation (Amdahl's serial fraction) also limits K-Means.
- The aggregation finishes in under 2 s, which is too short to scale. Task scheduling and shuffle overhead dominate,
  which is the expected small-data effect.
- In the cloud run, use a larger input (3–12 months of NYC TLC data, 10–40M rows) so the work per node is large enough
  to amortise these overheads.
