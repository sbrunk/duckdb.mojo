"""GPU cosine distance DuckDB extension written in Mojo.

Adapts the warp-level GPU kernel from `examples/gpu_knn.mojo` into a loadable
DuckDB V2 extension registering:

    mojo_gpu_cosine_distance(emb FLOAT[256], query FLOAT[256]) -> FLOAT

Processes an entire DuckDB chunk (up to 2048 rows) in one GPU launch, reusing a
per-thread `DeviceContext` and preallocated host/device buffers via `LocalState`.

Example SQL:
    LOAD 'mojo_gpu_knn';
    SELECT id FROM emb
    ORDER BY mojo_gpu_cosine_distance(v, (SELECT v FROM queries WHERE qid = 0))
    LIMIT 10;
"""

from duckdb._libduckdb_v2 import duckdb_v2_extension_input
from duckdb import (
    Extension,
    LocalState,
    LogicalType,
    ScalarArgs,
    ScalarFunction,
    TypeId,
    VectorWriter,
    init_callback,
)
from max.gpu import block_idx, lane_id, warp_id, WARP_SIZE
from max.gpu.host import DeviceBuffer, DeviceContext, HostBuffer
from max.gpu.primitives import warp
from std.math import sqrt

comptime K = 256  # embedding dimension
comptime MAX_CHUNK = 2048  # standard DuckDB vector size
comptime ROWS_PER_BLOCK = 8  # one 32-lane warp per row
comptime ROW_F32 = K // 32


def cosine_chunk_kernel(
    emb: Pointer[Float32, MutUntrackedOrigin],
    qs: Pointer[Float32, MutUntrackedOrigin],
    dist: Pointer[Float32, MutUntrackedOrigin],
    n_rows: Int64,
    query_is_const: Int64,
):
    """One warp per row: compute cosine distance 1 - dot(a, b) / (|a| * |b|)."""
    var row = Int(block_idx.x) * ROWS_PER_BLOCK + Int(warp_id())
    if row >= Int(n_rows):
        return
    var lane = Int(lane_id())
    var q_row = 0 if query_is_const != 0 else row
    var a = emb.unsafe_offset(row * K + lane * ROW_F32).unsafe_load[width=ROW_F32]()
    var b = qs.unsafe_offset(q_row * K + lane * ROW_F32).unsafe_load[width=ROW_F32]()
    var dot = warp.sum(a * b)
    var na = sqrt(warp.sum(a * a))
    var nb = sqrt(warp.sum(b * b))
    if lane == 0:
        var denom = na * nb
        dist[unsafe_offset=row] = Float32(1) - dot / denom if denom != 0 else Float32(1)


struct GpuKnnState(LocalState):
    var ctx: DeviceContext[]
    var emb_host: HostBuffer[DType.float32]
    var q_host: HostBuffer[DType.float32]
    var dist_host: HostBuffer[DType.float32]
    var emb_dev: DeviceBuffer[DType.float32]
    var q_dev: DeviceBuffer[DType.float32]
    var dist_dev: DeviceBuffer[DType.float32]

    def __init__(out self) raises:
        self.ctx = DeviceContext()
        self.emb_host = self.ctx.enqueue_create_host_buffer[DType.float32](MAX_CHUNK * K)
        self.q_host = self.ctx.enqueue_create_host_buffer[DType.float32](MAX_CHUNK * K)
        self.dist_host = self.ctx.enqueue_create_host_buffer[DType.float32](MAX_CHUNK)
        self.emb_dev = self.ctx.enqueue_create_buffer[DType.float32](MAX_CHUNK * K)
        self.q_dev = self.ctx.enqueue_create_buffer[DType.float32](MAX_CHUNK * K)
        self.dist_dev = self.ctx.enqueue_create_buffer[DType.float32](MAX_CHUNK)
        self.ctx.synchronize()

    @staticmethod
    def init() raises -> Self:
        return Self()


def gpu_cosine_chunk(mut args: ScalarArgs, mut out: VectorWriter) raises:
    var n = args.size()
    if n == 0:
        return
    if n > MAX_CHUNK:
        raise Error("chunk size exceeds MAX_CHUNK (2048)")

    ref st = args.local_state[GpuKnnState]()
    var emb_col = args.column[Array[Float32, K]](0)
    var q_col = args.column[Array[Float32, K]](1)

    var emb_ptr = st.emb_host.unsafe_ptr()
    var q_ptr = st.q_host.unsafe_ptr()
    var valid = List[Bool](capacity=n)

    var q_const = q_col.is_constant()
    var q_const_valid = False
    if q_const:
        var q0 = q_col.get(0)
        if q0:
            q_const_valid = True
            var arr = q0.take()
            for j in range(K):
                q_ptr[unsafe_offset=j] = arr[j]

    for row in range(n):
        var e = emb_col.get(row)
        if not e:
            valid.append(False)
            for j in range(K):
                emb_ptr[unsafe_offset=row * K + j] = Float32(0)
            continue
        var e_arr = e.take()
        if q_const:
            if not q_const_valid:
                valid.append(False)
                continue
        else:
            var q = q_col.get(row)
            if not q:
                valid.append(False)
                continue
            var q_arr = q.take()
            for j in range(K):
                q_ptr[unsafe_offset=row * K + j] = q_arr[j]
        valid.append(True)
        for j in range(K):
            emb_ptr[unsafe_offset=row * K + j] = e_arr[j]

    st.ctx.enqueue_copy(dst_buf=st.emb_dev, src_buf=st.emb_host)
    st.ctx.enqueue_copy(dst_buf=st.q_dev, src_buf=st.q_host)
    var grid = (n + ROWS_PER_BLOCK - 1) // ROWS_PER_BLOCK
    st.ctx.enqueue_function[cosine_chunk_kernel](
        st.emb_dev,
        st.q_dev,
        st.dist_dev,
        Int64(n),
        Int64(1 if q_const else 0),
        grid_dim=grid,
        block_dim=ROWS_PER_BLOCK * WARP_SIZE,
    )
    st.ctx.enqueue_copy(dst_buf=st.dist_host, src_buf=st.dist_dev)
    st.ctx.synchronize()

    var dist_ptr = st.dist_host.unsafe_ptr()
    for row in range(n):
        if valid[row]:
            out.write(row, dist_ptr[unsafe_offset=row])
        else:
            out.write_null(row)


def init(ext: Extension) raises:
    var vec_t = LogicalType.array(LogicalType(TypeId.FLOAT), K)
    ext.register(
        ScalarFunction.from_chunk_function[gpu_cosine_chunk](
            "mojo_gpu_cosine_distance",
            [vec_t.copy(), vec_t^],
            LogicalType(TypeId.FLOAT),
            init=init_callback[GpuKnnState](),
        )
    )


@export("mojo_gpu_knn_init_c_api_v2")
def mojo_gpu_knn_init_c_api_v2(input: Pointer[duckdb_v2_extension_input, MutUntrackedOrigin]) abi("C"):
    Extension.run[init](input)
