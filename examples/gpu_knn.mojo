"""Exact GPU k-nearest-neighbor search over a DuckDB embedding table.

Uploads unit-length embeddings once, scores each row against all queries in one
GPU pass, and selects `TOP_K` on the host.

Needs the `gpu` environment (`max.gpu`):

    pixi run -e gpu mojo run examples/gpu_knn.mojo
"""

import duckdb
from duckdb import Connection
from max.gpu import block_idx, lane_id, warp_id, WARP_SIZE
from max.gpu.primitives import warp
from max.gpu.host import DeviceContext
from std.math import sqrt
from std.memory import unsafe_memcpy
from std.sys import has_accelerator
from std.time import perf_counter_ns

comptime N = 200_000  # rows in the table
comptime K = 256  # embedding dimension
comptime QUERIES = 20
comptime TOP_K = 10
comptime ROWS_PER_BLOCK = 8  # one warp per row
comptime ROW_F32 = K // 32  # values per lane, the 32 lanes of a warp cover one row
comptime SCAN_BLOCK = 16  # host top-k: distances per step
comptime REPS = 3  # timed batches


def cosine_kernel(
    emb: Pointer[Float32, MutUntrackedOrigin],
    qs: Pointer[Float32, MutUntrackedOrigin],
    dist: Pointer[Float32, MutUntrackedOrigin],
    M: Int64,  # query count, Int64 because kernel arguments need a fixed width
):
    """One warp per row: load row once into registers, score against all M
    unit-length queries, write QUERIES x N distances."""
    var row = Int(block_idx.x) * ROWS_PER_BLOCK + Int(warp_id())
    var lane = Int(lane_id())
    var slice = emb.unsafe_offset(row * K + lane * ROW_F32).unsafe_load[width=ROW_F32]()
    var rnorm = sqrt(warp.sum(slice * slice))
    for qid in range(Int(M)):
        var q = qs.unsafe_offset(qid * K + lane * ROW_F32).unsafe_load[width=ROW_F32]()
        var dot = warp.sum(slice * q)
        if lane == 0:
            dist[unsafe_offset=qid * N + row] = Float32(1) - dot / rnorm if rnorm != 0 else Float32(1)


def top_k(dist: Pointer[Float32, _], qid: Int) -> List[Int64]:
    """Indices of the TOP_K smallest distances of query `qid`, nearest first."""
    var best = Array[Int64, TOP_K](fill=Int64(0))
    var best_d = Array[Float32, TOP_K](fill=Float32.max_finite)
    var worst = Float32.max_finite
    for row in range(0, N, SCAN_BLOCK):
        var block = dist.unsafe_offset(qid * N + row).unsafe_load[width=SCAN_BLOCK]()
        # Skip block if no element can beat worst.
        if block.reduce_min() >= worst:
            continue
        for j in range(SCAN_BLOCK):
            var d = block[j]
            if d < worst:
                var pos = TOP_K - 1
                while pos > 0 and best_d[pos - 1] > d:
                    best[pos] = best[pos - 1]
                    best_d[pos] = best_d[pos - 1]
                    pos -= 1
                best[pos] = Int64(row + j)
                best_d[pos] = d
                worst = best_d[TOP_K - 1]
    var ids = List[Int64](capacity=TOP_K)
    for i in range(TOP_K):
        ids.append(best[i])
    return ids^


def copy_vectors(con: Connection, sql: String, dest: Pointer[Float32, MutUntrackedOrigin]) raises:
    """Copy a FLOAT[K] column into a contiguous row-major buffer."""
    var offset = 0
    for chunk in con.execute(sql).chunks():
        var values = chunk.array_span[Float32](0)
        if not values:
            raise Error("expected a flat FLOAT[K] column without NULLs")
        var span = values.value()
        unsafe_memcpy(dest=dest.unsafe_offset(offset), src=span.unsafe_ptr(), count=len(span))
        offset += len(span)


def ms(start: Int, end: Int) -> Float64:
    return Float64(end - start) / 1e6


def fmt(x: Float64) -> String:
    return String(Float64(Int(x * 1000 + 0.5)) / 1000)


def main() raises:
    comptime assert N % ROWS_PER_BLOCK == 0, "N must be a multiple of ROWS_PER_BLOCK"
    comptime assert N % SCAN_BLOCK == 0, "N must be a multiple of SCAN_BLOCK"
    comptime if not has_accelerator():
        print("No GPU found, nothing to compare.")
        return
    if WARP_SIZE != 32:
        raise Error("this example assumes 32-lane warps")

    var con = duckdb.connect()
    var random_vector = String(
        "list_transform(range(", K, "), lambda x: random()::FLOAT)::FLOAT[", K, "]"
    )
    # Cosine distance is scale invariant, so both tables store unit-length
    # vectors and the GPU never needs a query norm.
    var normalize = String(
        "list_transform(v, lambda x: x / sqrt(array_inner_product(v, v)))::FLOAT[", K, "]"
    )
    _ = con.execute(
        String(
            "SELECT setseed(0.42);",
            "CREATE TABLE emb AS SELECT id, ", normalize, " AS v FROM (SELECT i AS id, ",
            random_vector, " AS v FROM range(", N, ") t(i));",
            "CREATE TABLE queries AS SELECT qid, ", normalize, " AS v FROM (SELECT i AS qid, ",
            random_vector, " AS v FROM range(", QUERIES, ") t(i));",
        )
    )
    print("Table: ", N, " rows of FLOAT[", K, "], ", QUERIES, " queries", sep="")

    # ---- DuckDB (CPU) ----
    # qid -1 is an untimed warm-up run of query 0.
    var cpu_results = List[List[Int64]]()
    var start = perf_counter_ns()
    for qid in range(-1, QUERIES):
        if qid == 0:
            start = perf_counter_ns()
        var sql = String(
            "SELECT id FROM emb ORDER BY array_cosine_distance(v, ",
            "(SELECT v FROM queries WHERE qid = ", max(qid, 0), ")) LIMIT ", TOP_K,
        )
        var ids = con.execute(sql).get[Int64]()
        if qid >= 0:
            cpu_results.append(ids^)
    var cpu_ms = ms(start, perf_counter_ns())

    # ---- GPU ----
    var ctx = DeviceContext()
    var emb_host = ctx.enqueue_create_host_buffer[DType.float32](N * K)
    var q_host = ctx.enqueue_create_host_buffer[DType.float32](QUERIES * K)
    var dist_host = ctx.enqueue_create_host_buffer[DType.float32](N * QUERIES)
    var emb_dev = ctx.enqueue_create_buffer[DType.float32](N * K)
    var q_dev = ctx.enqueue_create_buffer[DType.float32](QUERIES * K)
    var dist_dev = ctx.enqueue_create_buffer[DType.float32](N * QUERIES)
    ctx.synchronize()

    # One-time cost: read the table out of DuckDB and upload it.
    var upload_start = perf_counter_ns()
    copy_vectors(con, "SELECT v FROM emb ORDER BY id", emb_host.unsafe_ptr())
    ctx.enqueue_copy(dst_buf=emb_dev, src_buf=emb_host)
    ctx.synchronize()
    var upload_ms = ms(upload_start, perf_counter_ns())
    copy_vectors(con, "SELECT v FROM queries ORDER BY qid", q_host.unsafe_ptr())

    # Timed batch: upload queries, run kernel, copy distances back, host top-k.
    # Best of REPS (first launch compiles the kernel).
    var mismatches = 0
    var gpu_ms = Float64.max
    for _ in range(REPS):
        var start = perf_counter_ns()
        ctx.enqueue_copy(q_dev, q_host)
        ctx.enqueue_function[cosine_kernel](
            emb_dev, q_dev, dist_dev, Int64(QUERIES),
            grid_dim=N // ROWS_PER_BLOCK, block_dim=ROWS_PER_BLOCK * WARP_SIZE,
        )
        ctx.enqueue_copy(dst_buf=dist_host, src_buf=dist_dev)
        ctx.synchronize()
        for qid in range(QUERIES):
            if top_k(dist_host.unsafe_ptr(), qid) != cpu_results[qid]:
                mismatches += 1
        gpu_ms = min(gpu_ms, ms(start, perf_counter_ns()))

    print("DuckDB array_cosine_distance: ", fmt(cpu_ms / QUERIES), " ms per query", sep="")
    print("GPU, table resident:          ", fmt(gpu_ms / QUERIES), " ms per query", sep="")
    print("  speedup:                    ", fmt(cpu_ms / gpu_ms), "x", sep="")
    print("  one-time upload:            ", fmt(upload_ms), " ms", sep="")
    print("Queries with a different top", TOP_K, ": ", mismatches, " of ", REPS * QUERIES, sep="")
