"""Fused tensor-core kNN for the batched fp16 top-k path (NVIDIA-only).

It computes per-query top-k via a tiled MMA `Q.Emb^T` (m16n8k8, transpose_b) fused
with a streaming per-query top-k, so the M x N similarity matrix is never
materialized: only Emb is read, and only M x k results are written.

This module is wired into `_run_topk_batch` in `gpu_kernels.mojo` behind the
`GPU_OP_TENSORCORE` env flag (default off) and a comptime NVIDIA gate. The gate
uses two different comptime queries depending on context:
  * Host functions (`run_tc_knn_batch`, `_run_tc_knn_for_kd`, and the routing
    branch in gpu_kernels) gate on `default_accelerator().is_nvidia_gpu()`, the
    host-context query. The in-kernel `is_nvidia_gpu()` triple check is always
    False in host context, so it cannot gate a host branch.
  * Kernel bodies (`tc_fused_knn_kernel`, `tc_merge_kernel`, `_tc_enorm_kernel`)
    gate on `is_nvidia_gpu()`, which is evaluated for the GPU compilation target.
On Apple both queries are comptime-False, so nothing that touches the `layout`
package's `TensorCore` is ever instantiated for the Metal target. The
module-level `from layout... import ...` lines are pure host-side imports that
type-check on every target (verified: a gated TensorCore kernel built with
`--emit shared-lib` for the Apple target compiles clean).

Shape (matches the reference): per M-tile of BM=128 queries, the fused
kernel grid-strides NBLOCKS=256 one-warp-grid-tile blocks over N in BN=64 chunks,
MMAs the BM x BN S-tile into fp32 registers, and updates a persistent per-thread
register top-k. Stage 2 (`merge_kernel`) reduces each query's NBLOCKS*k
candidates to the final k. The host tiles over M in BM-chunks and over the
supported embedding dims KD (768/384/1024/1536) via comptime instantiation.
Unsupported K falls back to the scalar path (the caller keeps the scalar driver).
"""

from std.sys.info import is_nvidia_gpu
from max.gpu.host.info import default_accelerator
from max.gpu import (
    WARP_SIZE,
    thread_idx,
    block_idx,
    warp_id as get_warp_id,
)
from max.gpu.sync import barrier
from max.gpu.memory import AddressSpace, async_copy_wait_all
from max.gpu.host import DeviceContext, DeviceBuffer
from std.memory import stack_allocation
from std.memory.alloc import alloc, Layout as MemLayout
from layout import Coord, Idx, row_major, TileTensor, TensorLayout
from layout.tile_tensor import stack_allocation as tile_stack_allocation
from layout.tile_io import copy_dram_to_sram_async
from layout.tensor_core import TensorCore
from std.math.uutils import udivmod
from std.math import sqrt


# ===-------------------------------------------------------------------===#
# Fused-kernel tile. BM=128 queries per launch.
# Small BN keeps the fp32 S-tile in shared memory: 128*64*4 = 32 KB, on
# top of the a and b stages.
# Grid-striding over N in BN-chunks fixes the grid at NBLOCKS, so the
# stage-2 cost of NBLOCKS*k per query stays bounded as N grows.
# ===-------------------------------------------------------------------===#
comptime TC_MMA_M = 16
comptime TC_MMA_N = 8
comptime TC_MMA_K = 8

comptime TC_BM = 128
comptime TC_BN = 64
comptime TC_BK = 32
comptime TC_WM = 64
comptime TC_WN = 32
comptime TC_NUM_WARPS = (TC_BM // TC_WM) * (TC_BN // TC_WN)  # 4
comptime TC_NUM_THREADS = TC_NUM_WARPS * WARP_SIZE  # 128, == TC_BM
comptime TC_NBLOCKS = 256

# Max k the fused register top-k supports: the per-thread bd/bi arrays
# are TC_K_CAP wide. The caller falls back to scalar above this k.
comptime TC_K_CAP = 64

# ===-------------------------------------------------------------------===#
# Metric selector. The MMA core (Q.Emb^T dot) is the same for all three.
# The distance epilogue and the norm-buffer semantics differ:
#   COSINE (0): cd = 1 - dot/(|q|*|e|)         norms = L2 norm (sqrt of sum sq)
#   L2     (1): cd = |q|^2 + |e|^2 - 2*dot     norms = squared L2 norm (no sqrt)
#   IP     (2): cd = -dot                       norms = unused
# Top-k is by smallest cd, tie-break on (cd, rowid).
# `metric` is comptime, so the epilogue has no runtime branch.
# ===-------------------------------------------------------------------===#
comptime TC_METRIC_COSINE = 0
comptime TC_METRIC_L2 = 1
comptime TC_METRIC_IP = 2


# Whether the fused tensor-core path supports this (K, k). The listed dims
# are the comptime-instantiated ones, and k must fit TC_K_CAP.
# The caller picks fused or scalar from this.
def tc_knn_supported(K: Int, k: Int) -> Bool:
    if k <= 0 or k > TC_K_CAP:
        return False
    if K == 768 or K == 384 or K == 1024 or K == 1536:
        return True
    return False


# ===-------------------------------------------------------------------===#
# Stage 1: fused MMA GEMM plus a per-block, per-query streaming top-k over
# the N-slab. KD is comptime, which makes KCH = KD // TC_BK comptime.
# q is this M-tile's BM x KD query tile, e the full resident N x KD matrix.
# ===-------------------------------------------------------------------===#
def tc_fused_knn_kernel[
    KD: Int, metric: Int, QLayout: TensorLayout, ELayout: TensorLayout,
](
    q: TileTensor[DType.float16, QLayout, MutUntrackedOrigin],
    e: TileTensor[DType.float16, ELayout, MutUntrackedOrigin],
    qnorm: Pointer[Scalar[DType.float32], MutUntrackedOrigin],
    enorm: Pointer[Scalar[DType.float32], MutUntrackedOrigin],
    cand_dist: Pointer[Scalar[DType.float32], MutUntrackedOrigin],
    cand_id: Pointer[Scalar[DType.int64], MutUntrackedOrigin],
    n_rows_dp: Int64,
    k_dp: Int64,
    nblocks_dp: Int64,
):
    var n_rows = Int(n_rows_dp)
    var k = Int(k_dp)
    comptime if is_nvidia_gpu():
        comptime assert TC_BM == TC_NUM_THREADS  # one query row per thread
        var mma = TensorCore[
            DType.float32, DType.float16,
            Coord(Idx[TC_MMA_M], Idx[TC_MMA_N], Idx[TC_MMA_K]),
            transpose_b=True,
        ]()

        var warp_id = get_warp_id()
        var warp_y, warp_x = udivmod(warp_id, TC_BN // TC_WN)

        var a_smem = tile_stack_allocation[
            dtype=DType.float16, address_space=AddressSpace.shared,
        ](row_major[TC_BM, TC_BK]())
        var b_smem = tile_stack_allocation[
            dtype=DType.float16, address_space=AddressSpace.shared,
        ](row_major[TC_BN, TC_BK]())
        var s_smem = tile_stack_allocation[
            dtype=DType.float32, address_space=AddressSpace.shared,
        ](row_major[TC_BM, TC_BN]())

        var c_reg = tile_stack_allocation[
            dtype=DType.float32, address_space=AddressSpace.local,
        ](row_major[TC_WM // TC_MMA_M, (TC_WN * 4) // TC_MMA_N]()).fill(0.0)

        var tid = Int(thread_idx.x)

        # Per-thread register top-k for this thread's query row.
        var bd = stack_allocation[TC_K_CAP, Scalar[DType.float32]]()
        var bi = stack_allocation[TC_K_CAP, Scalar[DType.int64]]()
        var cnt = 0

        comptime CPW = TC_BK // 4
        comptime CRows = TC_NUM_THREADS // CPW
        comptime KCH = KD // TC_BK  # K chunks (comptime via KD)
        comptime NSTRIDE = TC_NBLOCKS * TC_BN

        var n0 = Int(block_idx.x) * TC_BN
        while n0 < n_rows:
            _ = c_reg.fill(0.0)
            var nchunk = n0 // TC_BN
            for k_i in range(KCH):
                barrier()
                var A_dram_tile = q.tile[TC_BM, TC_BK](0, k_i)
                var B_dram_tile = e.tile[TC_BN, TC_BK](nchunk, k_i)
                copy_dram_to_sram_async[
                    thread_layout = row_major[CRows, CPW]()
                ](a_smem.vectorize[1, 4](), A_dram_tile.vectorize[1, 4]())
                copy_dram_to_sram_async[
                    thread_layout = row_major[CRows, CPW]()
                ](b_smem.vectorize[1, 4](), B_dram_tile.vectorize[1, 4]())
                async_copy_wait_all()
                barrier()

                var A_warp_tile = a_smem.tile[TC_WM, TC_BK](warp_y, 0)
                var B_warp_tile = b_smem.tile[TC_WN, TC_BK](warp_x, 0)
                comptime for mma_k in range(TC_BK // TC_MMA_K):
                    comptime for mma_m in range(TC_WM // TC_MMA_M):
                        comptime for mma_n in range(TC_WN // TC_MMA_N):
                            var c_reg_m_n = c_reg.tile[1, 4](mma_m, mma_n)
                            var A_mma_tile = A_warp_tile.tile[
                                TC_MMA_M, TC_MMA_K
                            ](mma_m, mma_k)
                            var B_mma_tile = B_warp_tile.tile[
                                TC_MMA_N, TC_MMA_K
                            ](mma_n, mma_k)
                            var a_reg = mma.load_a(A_mma_tile)
                            var b_reg = mma.load_b(B_mma_tile)
                            var d_reg = mma.mma_op(a_reg, b_reg, c_reg_m_n)
                            c_reg_m_n.copy_from(d_reg)

            var S_warp_tile = s_smem.tile[TC_WM, TC_WN](warp_y, warp_x)
            comptime for mma_m in range(TC_WM // TC_MMA_M):
                comptime for mma_n in range(TC_WN // TC_MMA_N):
                    var S_mma_tile = S_warp_tile.tile[TC_MMA_M, TC_MMA_N](
                        mma_m, mma_n
                    )
                    var c_reg_m_n = c_reg.tile[1, 4](mma_m, mma_n)
                    mma.store_d(S_mma_tile, c_reg_m_n)
            barrier()

            var qn = qnorm[unsafe_offset=tid]
            for nn in range(TC_BN):
                var row = n0 + nn
                if row >= n_rows:
                    break
                var dotv = rebind[Scalar[DType.float32]](s_smem[tid, nn])
                # Distance epilogue: the only part that varies by metric.
                # Norms follow TC_METRIC_* above.
                var cd: Float32
                comptime if metric == TC_METRIC_L2:
                    # Squared euclidean, with qn and enorm holding squared
                    # norms. On non-normalized data the subtraction cancels
                    # against the fp16 dot: see run_tc_knn_batch.
                    cd = qn + enorm[unsafe_offset=row] - Float32(2) * dotv
                elif metric == TC_METRIC_IP:
                    # Negative inner product, so top-k by largest dot.
                    # Norms unused per TC_METRIC_* above.
                    cd = -dotv
                else:
                    # Cosine (default): 1 - dot/(|q|*|e|). A zero norm
                    # gives cd = 0 instead of NaN, so such rows rank first.
                    var denom = enorm[unsafe_offset=row] * qn
                    cd = (
                        Float32(1) - dotv / denom if denom
                        != 0 else Float32(0)
                    )
                var ci = Int64(row)
                var accept = True
                if cnt >= k:
                    var wd = bd[unsafe_offset=k - 1]
                    var wi = bi[unsafe_offset=k - 1]
                    if cd > wd or (cd == wd and ci >= wi):
                        accept = False
                if accept:
                    var pos = cnt if cnt < k else k - 1
                    while pos > 0:
                        var pd = bd[unsafe_offset=pos - 1]
                        var pi = bi[unsafe_offset=pos - 1]
                        if pd > cd or (pd == cd and pi > ci):
                            bd[unsafe_offset=pos] = pd
                            bi[unsafe_offset=pos] = pi
                            pos -= 1
                        else:
                            break
                    bd[unsafe_offset=pos] = cd
                    bi[unsafe_offset=pos] = ci
                    if cnt < k:
                        cnt += 1
            barrier()
            n0 += NSTRIDE

        var out_base = (Int(block_idx.x) * TC_BM + tid) * k
        for j in range(k):
            if j < cnt:
                cand_dist[unsafe_offset=out_base + j] = bd[unsafe_offset=j]
                cand_id[unsafe_offset=out_base + j] = bi[unsafe_offset=j]
            else:
                cand_dist[unsafe_offset=out_base + j] = Float32(3.0e38)
                cand_id[unsafe_offset=out_base + j] = Int64(-1)


# ===-------------------------------------------------------------------===#
# Stage 2: per-query merge of nblocks*k candidates into the final k, one warp
# per query. The candidate layout [block*BM*k + m*k + j] matches the stage-1
# emit at `(block_idx.x*TC_BM + tid)*k`.
# ===-------------------------------------------------------------------===#
def tc_merge_kernel(
    cand_dist: Pointer[Scalar[DType.float32], MutUntrackedOrigin],
    cand_id: Pointer[Scalar[DType.int64], MutUntrackedOrigin],
    out_dist: Pointer[Scalar[DType.float32], MutUntrackedOrigin],
    out_id: Pointer[Scalar[DType.int64], MutUntrackedOrigin],
    Mq_dp: Int64,
    nblocks_dp: Int64,
    k_dp: Int64,
):
    var Mq = Int(Mq_dp)
    var nblocks = Int(nblocks_dp)
    var k = Int(k_dp)
    comptime if is_nvidia_gpu():
        var sd = stack_allocation[
            TC_K_CAP, Scalar[DType.float32],
            address_space = AddressSpace.SHARED,
        ]()
        var si = stack_allocation[
            TC_K_CAP, Scalar[DType.int64],
            address_space = AddressSpace.SHARED,
        ]()
        var scnt = stack_allocation[
            1, Scalar[DType.int32], address_space = AddressSpace.SHARED
        ]()

        var lane = Int(thread_idx.x)
        var mq = Int(block_idx.x)  # this block merges query mq
        if mq >= Mq:
            return
        if lane == 0:
            scnt[unsafe_offset=0] = 0
        barrier()

        var ncand = nblocks * k
        var nwaves = (ncand + WARP_SIZE - 1) // WARP_SIZE
        for w in range(nwaves):
            var c = lane + w * WARP_SIZE
            var my_d = Float32(3.0e38)
            var my_id = Int64(-1)
            if c < ncand:
                var b = c // k
                var j = c % k
                var idx = (b * Mq + mq) * k + j
                my_id = cand_id[unsafe_offset=idx]
                my_d = cand_dist[unsafe_offset=idx]
            for src in range(WARP_SIZE):
                barrier()
                if lane == src and my_id >= 0:
                    var cnt = Int(scnt[unsafe_offset=0])
                    var cd = my_d
                    var ci = my_id
                    var accept = True
                    if cnt >= k:
                        var wd = sd[unsafe_offset=k - 1]
                        var wi = si[unsafe_offset=k - 1]
                        if cd > wd or (cd == wd and ci >= wi):
                            accept = False
                    if accept:
                        var pos = cnt if cnt < k else k - 1
                        while pos > 0:
                            var pd = sd[unsafe_offset=pos - 1]
                            var pi = si[unsafe_offset=pos - 1]
                            if pd > cd or (pd == cd and pi > ci):
                                sd[unsafe_offset=pos] = pd
                                si[unsafe_offset=pos] = pi
                                pos -= 1
                            else:
                                break
                        sd[unsafe_offset=pos] = cd
                        si[unsafe_offset=pos] = ci
                        if cnt < k:
                            scnt[unsafe_offset=0] = Int32(cnt + 1)
        barrier()

        var cnt = Int(scnt[unsafe_offset=0])
        var j = lane
        while j < k:
            if j < cnt:
                out_dist[unsafe_offset=mq * k + j] = sd[unsafe_offset=j]
                out_id[unsafe_offset=mq * k + j] = si[unsafe_offset=j]
            else:
                out_dist[unsafe_offset=mq * k + j] = Float32(3.0e38)
                out_id[unsafe_offset=mq * k + j] = Int64(-1)
            j += WARP_SIZE


# ===-------------------------------------------------------------------===#
# Host driver for one comptime embedding dim KD. Tiles over M in BM-chunks.
# Each tile launches the stage-1 kernel, which reads the full N matrix once,
# and the stage-2 merge, then writes that tile's BM*k results into the
# caller's row-major M*k output.
# emb16 is the resident N x KD fp16 matrix and qs_dev the M x KD fp16
# queries. qnorm_dev and enorm_dev hold the host-precomputed fp32 norms with
# the semantics of TC_METRIC_* above. cand_* and merged_* are reused per tile.
# ===-------------------------------------------------------------------===#
def _run_tc_knn_for_kd[
    KD: Int, metric: Int
](
    ctx: DeviceContext,
    emb16: DeviceBuffer[DType.float16],
    qs_dev: DeviceBuffer[DType.float16],
    qnorm_dev: DeviceBuffer[DType.float32],
    enorm_dev: DeviceBuffer[DType.float32],
    n_rows: Int,
    M: Int,
    k: Int,
    out_ids: Pointer[Int64, MutUntrackedOrigin],
    out_dists: Pointer[Float32, MutUntrackedOrigin],
) raises:
    # Host gate: `default_accelerator().is_nvidia_gpu()`. The in-kernel
    # `is_nvidia_gpu()` is always False in host context, so it cannot gate
    # a host branch.
    comptime if default_accelerator().is_nvidia_gpu():
        var e_layout = row_major(n_rows, Idx[KD])
        var q_layout = row_major[TC_BM, KD]()

        var e_span = Span[Scalar[DType.float16], MutUntrackedOrigin](
            unsafe_ptr=emb16.unsafe_ptr()
            .unsafe_mut_cast[True]()
            .unsafe_origin_cast[MutUntrackedOrigin](),
            length=n_rows * KD,
        )
        var e_tensor = TileTensor[DType.float16, type_of(e_layout), MutUntrackedOrigin](
            e_span, e_layout
        )

        var nblocks = TC_NBLOCKS
        var cand_cap = nblocks * TC_BM * k
        var cand_dist_dev = ctx.enqueue_create_buffer[DType.float32](cand_cap)
        var cand_id_dev = ctx.enqueue_create_buffer[DType.int64](cand_cap)
        var merged_dist_dev = ctx.enqueue_create_buffer[DType.float32](
            TC_BM * k
        )
        var merged_id_dev = ctx.enqueue_create_buffer[DType.int64](TC_BM * k)
        ctx.synchronize()

        comptime fk = tc_fused_knn_kernel[KD, metric, type_of(q_layout), type_of(e_layout)]

        var q0 = 0
        while q0 < M:
            # The tile's real query count. The kernel always reads a full
            # BM rows from the passed q tile.
            var qcount = TC_BM
            if q0 + qcount > M:
                qcount = M - q0

            var q_sub = DeviceBuffer(
                ctx,
                qs_dev.unsafe_ptr().unsafe_offset(q0 * KD),
                TC_BM * KD,
                owning=False,
            )
            var q_span = Span[Scalar[DType.float16], MutUntrackedOrigin](
                unsafe_ptr=q_sub.unsafe_ptr()
                .unsafe_mut_cast[True]()
                .unsafe_origin_cast[MutUntrackedOrigin](),
                length=TC_BM * KD,
            )
            var q_tensor = TileTensor[
                DType.float16, type_of(q_layout), MutUntrackedOrigin
            ](q_span, q_layout)
            var qnorm_sub = qnorm_dev.unsafe_ptr().unsafe_offset(q0)

            ctx.enqueue_function[fk](
                q_tensor,
                e_tensor,
                qnorm_sub,
                enorm_dev.unsafe_ptr(),
                cand_dist_dev.unsafe_ptr(),
                cand_id_dev.unsafe_ptr(),
                Int64(n_rows),
                Int64(k),
                Int64(nblocks),
                grid_dim=nblocks,
                block_dim=TC_NUM_THREADS)
            ctx.enqueue_function[tc_merge_kernel](
                cand_dist_dev.unsafe_ptr(),
                cand_id_dev.unsafe_ptr(),
                merged_dist_dev.unsafe_ptr(),
                merged_id_dev.unsafe_ptr(),
                Int64(TC_BM),
                Int64(nblocks),
                Int64(k),
                grid_dim=TC_BM,
                block_dim=WARP_SIZE)
            # Merged rows [0, qcount) are contiguous and map onto the
            # caller's row-major M*k output at [q0*k, q0*k + qcount*k). The
            # merged buffer holds a whole BM*k tile, so only qcount rows copy.
            var merged_dist_tile = DeviceBuffer(
                ctx, merged_dist_dev.unsafe_ptr(), qcount * k, owning=False,
            )
            var merged_id_tile = DeviceBuffer(
                ctx, merged_id_dev.unsafe_ptr(), qcount * k, owning=False,
            )
            ctx.enqueue_copy(out_dists.unsafe_offset(q0 * k), merged_dist_tile)
            ctx.enqueue_copy(out_ids.unsafe_offset(q0 * k), merged_id_tile)
            ctx.synchronize()
            q0 += TC_BM


# Runtime K to the comptime KD specialization. `metric` is already comptime,
# so one four-arm K chain covers every (KD, metric) pair.
def _run_tc_knn_for_metric[metric: Int](
    ctx: DeviceContext,
    emb16: DeviceBuffer[DType.float16],
    qs_dev: DeviceBuffer[DType.float16],
    qnorm_dev: DeviceBuffer[DType.float32],
    enorm_dev: DeviceBuffer[DType.float32],
    n_rows: Int,
    M: Int,
    k: Int,
    K: Int,
    out_ids: Pointer[Int64, MutUntrackedOrigin],
    out_dists: Pointer[Float32, MutUntrackedOrigin],
) raises:
    if K == 768:
        _run_tc_knn_for_kd[768, metric](
            ctx, emb16, qs_dev, qnorm_dev, enorm_dev,
            n_rows, M, k, out_ids, out_dists,
        )
    elif K == 384:
        _run_tc_knn_for_kd[384, metric](
            ctx, emb16, qs_dev, qnorm_dev, enorm_dev,
            n_rows, M, k, out_ids, out_dists,
        )
    elif K == 1024:
        _run_tc_knn_for_kd[1024, metric](
            ctx, emb16, qs_dev, qnorm_dev, enorm_dev,
            n_rows, M, k, out_ids, out_dists,
        )
    elif K == 1536:
        _run_tc_knn_for_kd[1536, metric](
            ctx, emb16, qs_dev, qnorm_dev, enorm_dev,
            n_rows, M, k, out_ids, out_dists,
        )
    else:
        raise Error("tc_knn: unsupported K (guard tc_knn_supported)")


# ===-------------------------------------------------------------------===#
# Top-level fused batched fp16 driver. Builds the fp16 query tile and the
# fp32 norms on the host, uploads once, then dispatches to the comptime
# (KD, metric) driver. For cosine it returns the same ids and distances as
# the scalar batched path for the supported (K, k).
#
# L2 is validated only for normalized data: |q|^2 + |e|^2 - 2*dot is exact
# when |q|^2 = |e|^2 = 1. On non-normalized data with close norms the
# subtraction cancels against the lower-precision fp16 dot and the ranking
# degrades. A stable form needs fp32 or tf32 MMA inputs, which is not
# implemented. Cosine and IP are unaffected.
# ===-------------------------------------------------------------------===#
def run_tc_knn_batch(
    ctx: DeviceContext,
    emb16: DeviceBuffer[DType.float16],
    n_rows: Int,
    K: Int,
    qs: Pointer[Float32, ImmUntrackedOrigin],
    M: Int,
    k: Int,
    metric: Int,
    out_ids: Pointer[Int64, MutUntrackedOrigin],
    out_dists: Pointer[Float32, MutUntrackedOrigin],
) raises:
    # `metric` is a runtime enum here, mapped onto the comptime instantiation
    # below. Norm-buffer semantics follow TC_METRIC_* above.
    comptime if default_accelerator().is_nvidia_gpu():
        # Host-side fp16 query tile, padded to a multiple of BM rows so the
        # kernel's full-BM q tile stays in bounds, plus the fp32 norms.
        var ntile = ((M + TC_BM - 1) // TC_BM) * TC_BM
        var qh16_mem = alloc(MemLayout[Float16](count=ntile * K)).into_managed()
        var qh16 = qh16_mem.unsafe_ptr().unsafe_origin_cast[MutUntrackedOrigin]()
        var qnorm_h_mem = alloc(MemLayout[Float32](count=ntile)).into_managed()
        var qnorm_h = qnorm_h_mem.unsafe_ptr().unsafe_origin_cast[MutUntrackedOrigin]()
        for m in range(M):
            var qoff = m * K
            var s = Float32(0)
            for i in range(K):
                var v = qs[unsafe_offset=qoff + i]
                qh16[unsafe_offset=qoff + i] = v.cast[DType.float16]()
                s += v * v
            # Cosine stores sqrt(s), the other metrics store s. IP never
            # reads it, and it is filled so the kernel's reads are defined.
            # Norms follow TC_METRIC_* above.
            if metric == TC_METRIC_COSINE:
                qnorm_h[unsafe_offset=m] = sqrt(s)
            else:
                qnorm_h[unsafe_offset=m] = s
        # Pad rows are zeros with qnorm 1, which keeps the cosine denom
        # non-zero. Their outputs are dropped by the qcount cut.
        for m in range(M, ntile):
            var qoff = m * K
            for i in range(K):
                qh16[unsafe_offset=qoff + i] = Float16(0)
            qnorm_h[unsafe_offset=m] = Float32(1)

        var qs_dev = ctx.enqueue_create_buffer[DType.float16](ntile * K)
        var qnorm_dev = ctx.enqueue_create_buffer[DType.float32](ntile)
        var enorm_dev = ctx.enqueue_create_buffer[DType.float32](n_rows)
        ctx.synchronize()
        ctx.enqueue_copy(qs_dev, qh16)
        var qnorm_imm = Pointer[Float32, ImmUntrackedOrigin](
            unsafe_from_address=Int(qnorm_h)
        )
        ctx.enqueue_copy(qnorm_dev, qnorm_imm)

        # Emb norms, squared or square-rooted per TC_METRIC_* above.
        # `_tc_enorm_kernel` takes that choice as a flag.
        var enorm_squared = Int(1) if metric != TC_METRIC_COSINE else Int(0)
        ctx.enqueue_function[_tc_enorm_kernel](
            emb16.unsafe_ptr(),
            enorm_dev.unsafe_ptr(),
            Int64(n_rows),
            Int64(K),
            Int64(enorm_squared),
            grid_dim=n_rows,
            block_dim=WARP_SIZE)
        ctx.synchronize()

        # Runtime metric to comptime instantiation. Each (K, metric) pair is
        # a separate specialization.
        if metric == TC_METRIC_L2:
            _run_tc_knn_for_metric[TC_METRIC_L2](
                ctx, emb16, qs_dev, qnorm_dev, enorm_dev,
                n_rows, M, k, K, out_ids, out_dists,
            )
        elif metric == TC_METRIC_IP:
            _run_tc_knn_for_metric[TC_METRIC_IP](
                ctx, emb16, qs_dev, qnorm_dev, enorm_dev,
                n_rows, M, k, K, out_ids, out_dists,
            )
        else:
            _run_tc_knn_for_metric[TC_METRIC_COSINE](
                ctx, emb16, qs_dev, qnorm_dev, enorm_dev,
                n_rows, M, k, K, out_ids, out_dists,
            )

        deinit(qh16_mem^)
        deinit(qnorm_h_mem^)


# Per-row norm of the fp16 matrix, one warp per row. `squared == 0` returns
# the square root, else the sum of squares. Squares are taken on the fp16
# values widened to fp32, so the cosine denom matches the scalar f16 path
# bit for bit.
def _tc_enorm_kernel(
    emb: Pointer[Scalar[DType.float16], MutUntrackedOrigin],
    enorm: Pointer[Scalar[DType.float32], MutUntrackedOrigin],
    n_rows_dp: Int64,
    K_dp: Int64,
    squared_dp: Int64,
):
    var n_rows = Int(n_rows_dp)
    var K = Int(K_dp)
    var squared = Int(squared_dp)
    comptime if is_nvidia_gpu():
        from max.gpu.primitives import warp

        var row = Int(block_idx.x)
        if row >= n_rows:
            return
        var lane = Int(thread_idx.x)
        var base = row * K
        var na = Float32(0)
        var i = lane
        while i < K:
            var av = emb[unsafe_offset=base + i].cast[DType.float32]()
            na += av * av
            i += WARP_SIZE
        na = warp.sum(na)
        if lane == 0:
            enorm[unsafe_offset=row] = na if squared != 0 else sqrt(na)
