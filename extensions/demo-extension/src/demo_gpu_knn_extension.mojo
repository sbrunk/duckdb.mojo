"""Exact GPU kNN DuckDB extension written in pure Mojo (~190 LOC).

Adapts `examples/gpu_knn.mojo` into a loadable DuckDB V2 extension with resident
GPU table pinning and batched warp-level cosine distance + SIMD block-skip top-k:

    SELECT mojo_gpu_pin('emb', id, v) FROM emb;
    SELECT * FROM mojo_gpu_knn('emb', [...]::FLOAT[128], 10);

    SELECT mojo_gpu_pin('queries', qid, qv) FROM queries;
    SELECT * FROM mojo_gpu_knn_batch('emb', 'queries', 10);
"""

from duckdb._libduckdb_v2 import duckdb_v2_extension_input
from duckdb import (
    AggregateFunction,
    AggregateState,
    BindArgs,
    Extension,
    LogicalType,
    ScanShared,
    TableColumns,
    TableFunction,
    TableFunctionImpl,
    TableOutput,
    TypeId,
)
from max.gpu import block_idx, lane_id, warp_id, WARP_SIZE
from max.gpu.host import DeviceBuffer, DeviceContext, HostBuffer
from max.gpu.primitives import warp
from std.collections import Dict
from std.ffi import _Global
from std.math import sqrt
from std.memory import unsafe_memcpy
from std.os import abort

comptime K = 128  # embedding dimension
comptime ROWS_PER_BLOCK = 8  # one 32-lane warp per row
comptime ROW_F32 = K // 32
comptime SCAN_BLOCK = 16  # SIMD block-skip width for host top-k


def cosine_kernel(
    emb: Pointer[Float32, MutUntrackedOrigin],
    qs: Pointer[Float32, MutUntrackedOrigin],
    dist: Pointer[Float32, MutUntrackedOrigin],
    n_rows: Int64,
    m_queries: Int64,
):
    """One warp per row: load unit-length row once, score against M unit queries."""
    var row = Int(block_idx.x) * ROWS_PER_BLOCK + Int(warp_id())
    if row >= Int(n_rows):
        return
    var lane = Int(lane_id())
    var a = emb.unsafe_offset(row * K + lane * ROW_F32).unsafe_load[width=ROW_F32]()
    for qid in range(Int(m_queries)):
        var q = qs.unsafe_offset(qid * K + lane * ROW_F32).unsafe_load[width=ROW_F32]()
        var dot = warp.sum(a * q)
        if lane == 0:
            dist[unsafe_offset=qid * Int(n_rows) + row] = Float32(1) - dot


struct PinnedTable(Movable):
    var ids: List[Int64]
    var n: Int
    var dev: DeviceBuffer[DType.float32]
    var host_norm: List[Float32]  # kept for query tables

    def __init__(out self, var ids: List[Int64], var dev: DeviceBuffer[DType.float32], var host_norm: List[Float32]):
        self.n = len(ids)
        self.ids = ids^
        self.dev = dev^
        self.host_norm = host_norm^


struct GpuRegistry(Movable):
    var ctx: DeviceContext[]
    var tables: Dict[String, PinnedTable]
    var dist_cap: Int
    var dist_dev: DeviceBuffer[DType.float32]
    var dist_host: HostBuffer[DType.float32]

    def __init__(out self) raises:
        self.ctx = DeviceContext()
        self.tables = Dict[String, PinnedTable]()
        self.dist_cap = 1
        self.dist_dev = self.ctx.enqueue_create_buffer[DType.float32](1)
        self.dist_host = self.ctx.enqueue_create_host_buffer[DType.float32](1)
        self.ctx.synchronize()

    def ensure_dist(mut self, total: Int) raises:
        if total > self.dist_cap:
            self.dist_dev = self.ctx.enqueue_create_buffer[DType.float32](total)
            self.dist_host = self.ctx.enqueue_create_host_buffer[DType.float32](total)
            self.dist_cap = total


def _init_registry() -> GpuRegistry:
    try:
        return GpuRegistry()
    except e:
        abort(String("Failed to initialize GPU context: ", e))


comptime _REGISTRY = _Global["MojoGpuKnnRegistry", _init_registry]


def normalize_row[o: MutOrigin](src: Pointer[Float32, _], dst: Pointer[Float32, o]):
    var sq: Float32 = 0
    for j in range(K):
        var x = src[unsafe_offset=j]
        sq += x * x
    var inv = Float32(1) / sqrt(sq) if sq > 0 else Float32(0)
    for j in range(K):
        dst[unsafe_offset=j] = src[unsafe_offset=j] * inv


def top_k_indices(dist: Pointer[Float32, _], offset: Int, n: Int, k: Int) -> Tuple[List[Int], List[Float32]]:
    """SIMD block-skip top-k selection (from examples/gpu_knn.mojo)."""
    var kk = min(k, n)
    var best_i = List[Int](length=kk, fill=0)
    var best_d = List[Float32](length=kk, fill=Float32.max_finite)
    var worst = Float32.max_finite
    var row = 0
    while row + SCAN_BLOCK <= n:
        var block = dist.unsafe_offset(offset + row).unsafe_load[width=SCAN_BLOCK]()
        if block.reduce_min() < worst:
            for j in range(SCAN_BLOCK):
                var d = block[j]
                if d < worst:
                    var pos = kk - 1
                    while pos > 0 and best_d[pos - 1] > d:
                        best_i[pos] = best_i[pos - 1]
                        best_d[pos] = best_d[pos - 1]
                        pos -= 1
                    best_i[pos] = row + j
                    best_d[pos] = d
                    worst = best_d[kk - 1]
        row += SCAN_BLOCK
    while row < n:
        var d = dist[unsafe_offset=offset + row]
        if d < worst:
            var pos = kk - 1
            while pos > 0 and best_d[pos - 1] > d:
                best_i[pos] = best_i[pos - 1]
                best_d[pos] = best_d[pos - 1]
                pos -= 1
            best_i[pos] = row
            best_d[pos] = d
            worst = best_d[kk - 1]
        row += 1
    return (best_i^, best_d^)


struct PinState(AggregateState):
    comptime Result = Int64
    var name: String
    var ids: List[Int64]
    var vecs: List[Float32]

    def __init__(out self):
        self.name = ""
        self.ids = List[Int64]()
        self.vecs = List[Float32]()

    def update(mut self, name: String, id: Int64, vec: Array[Float32, K]):
        if self.name.byte_length() == 0:
            self.name = name
        self.ids.append(id)
        var base = len(self.vecs)
        self.vecs.resize(base + K, Float32(0))
        normalize_row(vec.unsafe_ptr(), self.vecs.unsafe_ptr().unsafe_offset(base))

    def combine(mut self, ref other: Self) raises:
        if self.name.byte_length() == 0:
            self.name = other.name
        for i in range(len(other.ids)):
            self.ids.append(other.ids[i])
        var base = len(self.vecs)
        var extra = len(other.vecs)
        if extra > 0:
            self.vecs.resize(base + extra, Float32(0))
            unsafe_memcpy(dest=self.vecs.unsafe_ptr().unsafe_offset(base), src=other.vecs.unsafe_ptr(), count=extra)

    def finalize(self) raises -> Int64:
        var n = len(self.ids)
        if n == 0:
            return 0
        ref reg = _REGISTRY.get_or_create_ptr()[]
        var host = reg.ctx.enqueue_create_host_buffer[DType.float32](n * K)
        var dev = reg.ctx.enqueue_create_buffer[DType.float32](n * K)
        reg.ctx.synchronize()
        unsafe_memcpy(dest=host.unsafe_ptr(), src=self.vecs.unsafe_ptr(), count=n * K)
        reg.ctx.enqueue_copy(dst_buf=dev, src_buf=host)
        reg.ctx.synchronize()
        reg.tables[self.name] = PinnedTable(self.ids.copy(), dev^, self.vecs.copy())
        return Int64(n)


struct KnnScanState(Movable):
    var next: Int
    def __init__(out self):
        self.next = 0


def run_gpu_knn(
    table_name: String,
    q_dev: DeviceBuffer[DType.float32],
    q_ids: List[Int64],
    k: Int,
) raises -> Tuple[List[Int64], List[Int64], List[Float32]]:
    ref reg = _REGISTRY.get_or_create_ptr()[]
    if table_name not in reg.tables:
        raise Error(String("table '", table_name, "' is not pinned; run SELECT mojo_gpu_pin('", table_name, "', id, v) FROM ..."))
    var n = reg.tables[table_name].n
    var m = len(q_ids)
    reg.ensure_dist(n * m)
    var grid = (n + ROWS_PER_BLOCK - 1) // ROWS_PER_BLOCK
    reg.ctx.enqueue_function[cosine_kernel](
        reg.tables[table_name].dev,
        q_dev,
        reg.dist_dev,
        Int64(n),
        Int64(m),
        grid_dim=grid,
        block_dim=ROWS_PER_BLOCK * WARP_SIZE,
    )
    reg.ctx.enqueue_copy(dst_buf=reg.dist_host, src_buf=reg.dist_dev)
    reg.ctx.synchronize()

    var out_qids = List[Int64](capacity=m * k)
    var out_ids = List[Int64](capacity=m * k)
    var out_dists = List[Float32](capacity=m * k)
    var dist_ptr = reg.dist_host.unsafe_ptr()
    ref emb_ids = reg.tables[table_name].ids
    for qi in range(m):
        var res = top_k_indices(dist_ptr, qi * n, n, k)
        ref idxs = res[0]
        ref ds = res[1]
        for j in range(len(idxs)):
            out_qids.append(q_ids[qi])
            out_ids.append(emb_ids[idxs[j]])
            out_dists.append(ds[j])
    return (out_qids^, out_ids^, out_dists^)


@fieldwise_init
struct GpuKnnSingle(TableFunctionImpl):
    comptime State = KnnScanState
    var ids: List[Int64]
    var dists: List[Float32]

    @staticmethod
    def bind(args: BindArgs, mut columns: TableColumns) raises -> Self:
        var name = args.constant[String](0).value()
        var q_opt = args.constant[Array[Float32, K]](1)
        var q = q_opt.take()
        var k = Int(args.constant[Int64](2).value())
        ref reg = _REGISTRY.get_or_create_ptr()[]
        var q_host = reg.ctx.enqueue_create_host_buffer[DType.float32](K)
        var q_dev = reg.ctx.enqueue_create_buffer[DType.float32](K)
        reg.ctx.synchronize()
        normalize_row(q.unsafe_ptr(), q_host.unsafe_ptr())
        reg.ctx.enqueue_copy(dst_buf=q_dev, src_buf=q_host)
        var q_ids = List[Int64](length=1, fill=Int64(0))
        var res = run_gpu_knn(name, q_dev, q_ids, k)
        columns.add[Int64]("id")
        columns.add[Float32]("dist")
        columns.set_cardinality(len(res[1]), exact=True)
        return Self(res[1].copy(), res[2].copy())

    def init(ref self, shared: ScanShared) raises -> KnnScanState:
        return KnnScanState()

    def scan(ref self, mut state: KnnScanState, mut out: TableOutput) raises -> Int:
        var rows = 0
        var total = len(self.ids)
        while rows < out.capacity() and state.next < total:
            out.write(rows, 0, self.ids[state.next])
            out.write(rows, 1, self.dists[state.next])
            state.next += 1
            rows += 1
        return rows


@fieldwise_init
struct GpuKnnBatch(TableFunctionImpl):
    comptime State = KnnScanState
    var qids: List[Int64]
    var ids: List[Int64]
    var dists: List[Float32]

    @staticmethod
    def bind(args: BindArgs, mut columns: TableColumns) raises -> Self:
        var emb_name = args.constant[String](0).value()
        var q_name = args.constant[String](1).value()
        var k = Int(args.constant[Int64](2).value())
        ref reg = _REGISTRY.get_or_create_ptr()[]
        if q_name not in reg.tables:
            raise Error(String("query table '", q_name, "' is not pinned"))
        var res = run_gpu_knn(emb_name, reg.tables[q_name].dev, reg.tables[q_name].ids, k)
        columns.add[Int64]("qid")
        columns.add[Int64]("id")
        columns.add[Float32]("dist")
        columns.set_cardinality(len(res[0]), exact=True)
        return Self(res[0].copy(), res[1].copy(), res[2].copy())

    def init(ref self, shared: ScanShared) raises -> KnnScanState:
        return KnnScanState()

    def scan(ref self, mut state: KnnScanState, mut out: TableOutput) raises -> Int:
        var rows = 0
        var total = len(self.ids)
        while rows < out.capacity() and state.next < total:
            out.write(rows, 0, self.qids[state.next])
            out.write(rows, 1, self.ids[state.next])
            out.write(rows, 2, self.dists[state.next])
            state.next += 1
            rows += 1
        return rows


def init(ext: Extension) raises:
    var vec_t = LogicalType.array(LogicalType(TypeId.FLOAT), K)
    ext.register(AggregateFunction.from_state["mojo_gpu_pin", PinState.update]())
    ext.register(
        TableFunction.from_impl[GpuKnnSingle](
            "mojo_gpu_knn",
            [LogicalType(TypeId.VARCHAR), vec_t^, LogicalType(TypeId.BIGINT)],
        )
    )
    ext.register(
        TableFunction.from_impl[GpuKnnBatch](
            "mojo_gpu_knn_batch",
            [LogicalType(TypeId.VARCHAR), LogicalType(TypeId.VARCHAR), LogicalType(TypeId.BIGINT)],
        )
    )


@export("mojo_gpu_knn_init_c_api_v2")
def mojo_gpu_knn_init_c_api_v2(input: Pointer[duckdb_v2_extension_input, MutUntrackedOrigin]) abi("C"):
    Extension.run[init](input)
