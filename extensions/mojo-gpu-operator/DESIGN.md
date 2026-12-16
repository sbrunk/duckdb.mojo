# Design of mojo-gpu-operator

Architecture of the GPU offload extension, how it hooks into DuckDB, and where
GPU planning differs from DuckDB's planner. For build and usage see
[README.md](README.md). For the C++/Mojo wire format see
[src/RAW_PLAN_CONTRACT.md](src/RAW_PLAN_CONTRACT.md).

## Overview

DuckDB handles parsing, binding, cardinality estimation, join ordering, filter
pushdown, and type/decimal resolution. This extension runs after DuckDB's
optimizer as a narrow plan rewrite:

1. Match an allow-listed subtree: an aggregate over filters, FK equi-joins, and
   table scans (or a vector search query).
2. Make the GPU-specific execution decisions in Mojo.
3. Replace the matched subtree with a single GPU source operator (`LogicalGpuAgg`),
   leaving outer operators (`ORDER BY`, `LIMIT`, projections) on stock DuckDB.

Anything outside the allow-list, and any runtime GPU error, falls back to stock
DuckDB.

```
SQL -> DuckDB bind + optimize (join order, pushdown, cardinality, types)
        |  [pre-hook: disable COMPRESSED_MATERIALIZATION]
        v
   optimized logical plan -- OptimizeNode walks bottom-up
        |
        +-- no match --------------------------> stock DuckDB
        |   match: Aggregate -> (Filter/Join/Get)
        v
   SerializeMatchedPlan -> RawPlan tape -> Mojo build_descriptor
        v
   LogicalGpuAgg -> PhysicalGpuAgg (SOURCE)
        |  nested Connection::Query materializes input columns
        v
   pin/upload (cold) or resident reuse (warm) -> GPU kernel -> result chunks
        v
   stock DuckDB operators above the subtree
```

| Concern | Owner | Notes |
|---|---|---|
| Join order and algorithm | DuckDB | Extension reads the resulting join tree |
| Filter pushdown | DuckDB | Arrives on `LogicalGet` as `table_filters` |
| Cardinality estimates | DuckDB | Used to pick the fact table |
| Expression and decimal binding | DuckDB | Extension reads bound exprs and `DecimalType::GetScale` |
| Input materialization | DuckDB | Nested `Connection::Query` feeds the GPU on cold runs |
| Outer operators (`ORDER BY`, `LIMIT`) | DuckDB | Run on GPU output chunks |
| Fact/dim split, aggregate strategy, residency, GPU kernels | Mojo | Decided in `build_descriptor` |

## DuckDB Integration and C++/Mojo Boundary

C++ ([src/gpu_operator.cpp](src/gpu_operator.cpp)) only implements the DuckDB
C++ ABI glue:

- **`GpuPreOptimize` (pre-optimizer hook):** temporarily disables
  `COMPRESSED_MATERIALIZATION` so group keys stay raw `VARCHAR` instead of
  `__internal_compress` projections. Restored immediately after optimization.
- **`OptimizeNode` / `TryRouteGeneric` (post-optimizer hook):** walks the
  optimized logical plan bottom-up, serializes matched subtrees into a flat
  int64 tape + string blob (`SerializeMatchedPlan`), and calls Mojo's
  `build_descriptor`. On acceptance, replaces the subtree with `LogicalGpuAgg`.
- **`PhysicalGpuAgg`:** a source operator (`IsSource() == true`) with no child
  operators. On a cold run it issues a nested `Connection::Query` to materialize
  input columns from DuckDB and feeds them to Mojo.

No DuckDB C++ types cross into Mojo. Mojo owns planning (`build_descriptor`),
the execution shuttle (`materialize_sql`, `feed_column`, `pin_finalize`), all
GPU kernels, and the aggregate resident cache.

## GPU Planning (`src/descriptor.mojo`)

### Fact vs. dimension tables

GPU kernels stream one table (one thread per row) and treat joined tables as
lookups. The planner picks the `LogicalGet` with the highest
`estimated_cardinality` as the fact table. Every other `LogicalGet` must attach
through an FK equi-join edge, resolved iteratively so snowflake schemas work
(e.g. TPC-H Q5: customer -> supplier -> nation).

### Aggregate strategies

DuckDB uses radix-partitioned hash aggregation. The GPU layer picks among four
strategies in [src/segreduce.mojo](src/segreduce.mojo) based on key cardinality
and hardware atomic support:

- **`UNGROUPED`** (0 keys): single global reduction.
- **`DENSE_GROUP`** (small key space, e.g. Q1 `returnflag x linestatus`, Q5
  `<= 25` nations): per-warp private accumulators + `warp.sum`, no atomics.
- **`SORT_SEGREDUCE`** (high-cardinality integer key, e.g. Q3 `orderkey`): adds
  `ORDER BY` to the materialize query, then assigns one warp per contiguous
  segment. Required on Apple GPUs because Metal lacks 64-bit atomics.
- **`HASH_GROUP`**: uses 64-bit atomics on NVIDIA, rewritten to
  `SORT_SEGREDUCE` on Apple.

### Expression lowering and compile-time specialization

DuckDB's `ExpressionExecutor` cannot run on the GPU. The planner compiles filter
and aggregate expressions into a small postfix integer program for `expr_vm`
([src/expr_vm.mojo](src/expr_vm.mojo)):
`LOAD_COL`, `PUSH_CONST`, `ADD`, `SUB`, `MUL`, `SELECT`, `OP_LOAD_DIM`, `OP_EQ`.

Two GPU-specific lowerings apply:

- **Joins become array gathers.** Dense surrogate primary keys lower to
  `OP_LOAD_DIM(dim[fact_key[row]])` instead of hash probes.
- **Host dimension folding.** Dimension-to-dimension joins (Q3 customer to
  orders) and correlated dimension predicates (Q5 `c_nationkey = s_nationkey`,
  via `OP_EQ` over two gathers) are folded on the host into lookup arrays keyed
  by the fact table before launch.

For recognized query shapes (Q1/Q5/Q6/Q14), Mojo `@parameter` specialization
(`seg_*_kernel_q*` + `eval_program_fast` in
[src/segreduce.mojo](src/segreduce.mojo)) replaces the `expr_vm` interpreter with
a branchless register evaluator at compile time (no runtime JIT needed). Results
are bit-identical to `expr_vm`. Kernel speedups over the interpreter:

- Apple M3 Max: 4.7x (Q1), 1.8x (Q6)
- RTX 4090: 17.9x (Q1), 5.5x (Q6)

Unrecognized shapes run `expr_vm` unchanged.

### Decimal exactness

Per-row products and per-block `warp.sum` partials stay in `int64` on the GPU.
Only the final cross-block reduction runs in `int128` on the host. Decimal sums
match DuckDB bit-for-bit, and averages match within double rounding.

### Decline heuristic

`_should_decline` in [src/descriptor.mojo](src/descriptor.mojo) declines
high-cardinality group-by (`SORT_SEGREDUCE` / `HASH_GROUP`, the Q3 shape) by
default so it runs on CPU. `UNGROUPED` and `DENSE_GROUP` are accepted.

- `GPU_OP_FORCE_HIGHCARD=1` overrides this for A/B testing.
- `GPU_OP_COSTMODEL=1` enables an optional minimum-row check on
  `est_cardinality` (`GPU_OP_COSTMODEL_MINROWS`, default 4096), off by default.

## Residency and Pin Cache

Host-to-device transfer dominates cold query runtime, so columns are materialized
once, uploaded to `DeviceBuffer`s, and reused across queries under a signature
(fact table, projected columns, filter constants).

- **Cold run:** DuckDB materializes columns, Mojo uploads them (`segreduce_upload`),
  then runs the kernel (`segreduce_run`). Cold runs do not beat stock DuckDB.
- **Warm run:** `pin_begin` returns `WARM`, C++ skips feeding columns, and
  `pin_finalize` re-runs the kernel directly on resident device buffers. Cold
  and warm share the same `assemble` path (`_pin2`) so results cannot diverge.

### kNN pin budget and LRU eviction

Embedding matrices are the largest GPU residents (~3 GB for 1M x 768 fp32). The
kNN pin registry (`ResidentPin` in [src/gpu_operator.cpp](src/gpu_operator.cpp))
caps total resident VRAM at `GPU_OP_PIN_BUDGET_MB` (default 4096 MB, `0` =
unbounded). Each entry tracks approximate VRAM bytes, an LRU tick, and an in-use
refcount:

- Adding a pin evicts the least recently used idle entries via
  `mojo_gpu_pin_free` / `_f16` until the new pin fits. On device OOM, it evicts
  and retries before raising a SQL error.
- An RAII `PinLease` holds the refcount across query execution so concurrent
  eviction cannot free a buffer in use. Active entries are skipped
  (`skipped_in_use`).
- SQL table functions expose cache control: `gpu_pin_status()`,
  `gpu_unpin(key)`, `gpu_unpin_all()`, and
  `gpu_pin_table(table, column [, precision])`.
- Tested by `bash extensions/mojo-gpu-operator/bench/pin_evict_test.sh`.

### Predicate-independent residency and GPU-direct decode (`GPU_OP_NATIVE_DECODE`)

By default, `_signature` includes filter constants, so changing a date range
triggers a cold run even though the resident columns already hold all rows.

Behind `GPU_OP_NATIVE_DECODE=1` (off by default), filter constants are removed
from `_signature` and passed as kernel launch parameters for Q1, Q5, Q6, and
Q14. For Q5 (which filters on dimensions `r_name` and `o_orderdate`), resident
buffers store raw dimension arrays and all nation labels so the kernel checks
region and date per launch. Any non-canonical filter shape falls back to the
constant-keyed signature.

For Q6, [src/native_decode.mojo](src/native_decode.mojo) also reads DuckDB's
compressed column segments directly from the live buffer manager and decodes
`UNCOMPRESSED` and `BITPACKING` (`CONSTANT`, `CONSTANT_DELTA`, `FOR`,
`DELTA_FOR`) on the GPU (~2.6x less host-to-device traffic). All six `lineitem`
fixed-width columns decode bit-identically on Apple and NVIDIA (6,001,215 rows,
0 mismatches, see `gpu_native_decode_check` and `bench/native_decode_test.mojo`).
Validity masks and string codecs (Dictionary/FSST) are not implemented.

### Why not a unified-memory allocator

On Apple Silicon, a custom `DBConfig.allocator` could in principle eliminate
uploads, but Mojo's GPU API has no buffer type that is both a stable
CPU-writable pointer for DuckDB and a valid GPU kernel argument. Resident pins
avoid that limitation.

## Vector Search (kNN)

`gpu_cosine_topk` and `gpu_cosine_topk_batch` run exact top-k search over a
resident embedding matrix (fp16 by default). On an RTX 4090 (warm, clustered
unit-norm embeddings):

- **vs. exact CPU scan:** ~40-57x faster. Cold pin cost breaks even after ~12
  queries.
- **vs. DuckDB `vss`/HNSW:** comparable or faster for single queries up to ~1M
  rows (fp16: 1M x 384 ~1.3 ms, 1M x 768 ~2.1 ms) with exact results, no index
  build, and half the memory. fp16 recall@10 is >= 0.99 (differences come only
  from floating-point ties). HNSW pulls ahead at multi-million scale where
  sublinear query time matters more than exact recall or VRAM (~3 GB at 1M x 768).

Single-query scalar kNN is already memory-bandwidth-bound (~912 GB/s on RTX
4090). For batched queries, `GPU_OP_TENSORCORE=1` (off by default) enables a
fused tiled MMA (`queries * emb^T`) with streaming per-query top-k, reading the
embeddings once per batch and never materializing the M x N score matrix:

- **NVIDIA tensor cores** ([src/tc_knn.mojo](src/tc_knn.mojo), `m16n8k8` fp16 ->
  fp32, `transpose_b`): up to ~60x per query at M=1000 over 1M x 768, ~69% of
  peak HBM bandwidth, recall@10 = 1.0. Supports cosine, L2 (`array_distance`),
  and inner product (`array_inner_product`) via `metric := 'l2'|'ip'` (raw
  non-normalized L2 suffers fp16 norm cancellation, normalized L2 is exact).
- **Apple Silicon 8x8 `simdgroup_matrix`**
  ([src/tc_knn_apple.mojo](src/tc_knn_apple.mojo), M1-M4): ~150 ms warm on M3
  for 100 queries over 1M x 1536 fp16 (top-10, exact match vs scalar scan, down
  from ~620 ms). Calls the 8x8 LLVM intrinsic directly (16x16 MMA is M5-only,
  and `layout.tensor_core` has no Apple path), running at ~10.1 TF/s fp16
  (~1.9x fp32 FMA). Stage-1 MMA takes ~50 ms vs a 39 ms issue limit, so further
  speedup needs scanning fewer rows (e.g. a bucketed prefilter). Cosine only.

When the flag is off or a shape is unsupported, execution falls back to the
scalar kernel.

## Performance

TPC-H sf1, warm medians from `benchmark_runner` (1 cold + 5 hot runs, `Verify()`
on every hot run):

| Query | RTX 4090 vs stock | Apple M3 Max vs stock |
|---|---|---|
| Q14 (FK join + promo `CASE`) | 0.64 ms vs 10.9 ms (16.9x) | 2.23 ms vs 6.92 ms (3.1x) |
| Q6 (filter + scalar sum) | 0.37 ms vs 2.9 ms (7.9x) | 2.02 ms vs 2.45 ms (1.2x) |
| Q5 (6-way join, grouped) | 1.59 ms vs 11.4 ms (7.2x) | 5.23 ms vs 9.74 ms (1.9x) |
| Q1 (grouped, 8 aggregates) | 2.04 ms vs 12.6 ms (6.2x) | 5.49 ms vs 14.5 ms (2.6x) |

First-run cold times on NVIDIA (including GPU init, JIT, and PCIe upload) are
~0.3-0.5 s for Q5/Q6/Q14 and ~1.6 s for Q1.

Measure warm timings with `benchmark_runner`, not the interactive DuckDB CLI:
repeating an identical query in the CLI hits result caching, while changing
constants triggers a cold pin rebuild. (Interactive CLI sessions can also show
blank output on repeated grouped queries due to a CLI rendering artifact. Piped
stdin and `benchmark_runner` `Verify()` return full, identical rows.)

## Hardware Portability and Build Notes

- Generic kernels avoid atomics (`warp.sum` + host `int128` reduction) and use
  `WARP_SIZE` ([src/gpu_platform.mojo](src/gpu_platform.mojo)).
- Target-specific code is gated at compile time: `is_nvidia_gpu()` /
  `is_amd_gpu()` / `is_apple_gpu()` inside kernels, and
  `has_nvidia_gpu_accelerator()` / `has_apple_gpu_accelerator()` on the host.
- `build.sh` emits a `.so` with `$ORIGIN` on Linux and a `.dylib` with
  `@loader_path` on macOS.
- **Linux/conda:** `pixi.toml` pins `c-compiler`/`cxx-compiler` on `linux-64` so
  both Mojo's linker and `build.sh` use conda gcc. macOS uses system clang.
- **NixOS:** prepend `/run/opengl-driver/lib` to `LD_LIBRARY_PATH` at runtime so
  `libcuda` is found (otherwise `cuInit` returns 999).

## Ruled-Out Approaches and Open Work

- **High-cardinality group-by (Q3) on GPU:** Q3 produces ~1.5M groups with light
  per-row work. Even with a native NVIDIA hash aggregate (`STRAT_HASH_GROUP`),
  GPU execution measured 0.87x at sf1 and 0.54x at sf10 against 16-thread stock
  DuckDB. Kept on CPU by `_should_decline`.
- **Cardinality-based cost model:** `est_cardinality` gives post-filter row
  counts, but the plan has no query-repeat signal. A cutoff high enough to avoid
  cold losses on small inputs would also reject queries that win once warm. Left
  as an opt-in hook (`GPU_OP_COSTMODEL=1`).
- **Semi-join pushdown into fact materialization:** pushing
  `WHERE fact_fk IN (SELECT dim_key FROM dim WHERE ...)` reduced Q5 fact rows
  33x (6.0M -> 0.18M), but ran 1.4-5x slower than a plain scan at sf1 and sf10
  because DuckDB already pushes dynamic filters internally (see
  `bench/semijoin_pushdown_probe.mojo`). Not pursued.
- **Aggregate `_pin2` eviction and host spill:** `_pin2` (KB-MB per entry) is
  still unbounded. Adding byte tracking and teardown to `GpuPinned`/`SegResident`
  is the next step. Host-tier spilling for evicted kNN pins is deferred.
- **Scope:** only FK join + filter + aggregate and vector kNN are offloaded.
  Other plan shapes stay on CPU by design.
