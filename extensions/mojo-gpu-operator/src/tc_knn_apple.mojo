"""Top-k cosine kNN on Apple Silicon (M1-M4) using the 8x8 `simdgroup_matrix` MMA.

Apple's counterpart to `tc_knn.mojo` (NVIDIA). A tiled MMA of `queries · embᵀ`
is fused with a per-query top-k kept in registers. The kernel reads the
embeddings once and writes M x k distances. Cosine metric, unit-normalized
inputs. The tie-break and the stage-2 merge follow the NVIDIA kernel, so a
result equals the output of a scalar single-query top-k.

One 32-thread block handles one grid-stride chunk of the embedding matrix.
`qsub` sets the tile height to qsub * 8 queries and the driver picks it from the
batch size. The driver pads the query tile to a whole number of tiles, so a batch
of one query runs a 16-row tile instead of a 128-row one. The reciprocal L2 norms
of the embeddings depend only on the pinned fp16 bytes, so the driver caches them
per pin and scans the matrix once per pin.

Apple-specific code is gated by `comptime if is_apple_gpu()` in kernels and
`default_accelerator().is_apple_gpu()` on the host. `layout.TensorCore` has no
Apple support, so `_mma8x8` calls the LLVM intrinsic directly.
"""

from std.sys import llvm_intrinsic
from std.sys.info import is_apple_gpu
from max.gpu.host.info import default_accelerator
from max.gpu import lane_id, block_idx, thread_idx
from max.gpu.primitives.warp import shuffle_xor
from max.gpu.memory import AddressSpace
from max.gpu.sync import barrier
from max.gpu.host import DeviceContext, DeviceBuffer
from std.memory import stack_allocation, unsafe_memcpy
from std.memory.alloc import alloc, Layout
from std.math import sqrt


# ===-------------------------------------------------------------------===#
# 8x8 simdgroup-matrix primitives: `_mma8x8` calls the Air MMA intrinsic.
# bench/apple_tc_knn_test.mojo checks the fused kernel against a scalar top-k.
# ===-------------------------------------------------------------------===#
comptime AP_MMA = 8  # 8x8x8 simdgroup-matrix shape
comptime FRAG8 = 2  # 8x8 = 64 elems / 32 lanes = 2 per lane

# Each 8-row Emb chunk is loaded once and multiplied against qsub blocks of 8
# queries, so AP_MM queries share one Emb-chunk read.
comptime AP_QSUB = 16  # query blocks of 8 per Emb pass (largest tile)
comptime AP_MM = AP_QSUB * AP_MMA  # 128 queries per M-tile (largest tile)
comptime AP_MN = 8  # embedding rows per MMA step / N-chunk
# Grid-stride blocks over N, one simdgroup each. More blocks mean more merge
# traffic in stage 2, and no extra stage-1 traffic.
comptime AP_NBLOCKS = 1024  # measured better than 2048 on M3
comptime AP_THREADS = 32  # one simdgroup per block
# Largest k the per-query shared top-k supports. The largest tile's shared
# footprint has to fit Apple's ~32 KB threadgroup:
#   sd/si   2*AP_MM*AP_K_CAP*4 = 16 KB
#   scnt    AP_MM*4            = 0.5 KB   => ~16.5 KB
comptime AP_K_CAP = 16


# Whether the Apple fused path supports this (K, k). K must be a multiple of
# 16, the largest tested dispatch. k must fit AP_K_CAP.
def tc_knn_apple_supported(K: Int, k: Int) -> Bool:
    if k <= 0 or k > AP_K_CAP:
        return False
    if K <= 0 or K % 16 != 0:
        return False
    # Match tc_knn's dims so the routing is symmetric.
    if K == 768 or K == 384 or K == 1024 or K == 1536:
        return True
    return False


def _mma8x8[
    a_type: DType, b_type: DType
](
    a: SIMD[a_type, FRAG8],
    b: SIMD[b_type, FRAG8],
    c: SIMD[DType.float32, FRAG8],
) -> SIMD[DType.float32, FRAG8]:
    """One 8x8x8 simdgroup-matrix multiply-accumulate: D = A @ B + C."""
    return llvm_intrinsic[
        "llvm.air.simdgroup_matrix_8x8_multiply_accumulate",
        SIMD[DType.float32, FRAG8],
    ](a, b, c)


# Sentinels for unused stage-1 top-k slots. SENT_D is below any real score
# (|dot * renorm| <= ~1e3). SENT_I exceeds every row id.
comptime SENT_D = -1.0e30
comptime SENT_I = 2147483647


@inline(.always)
def _selv(b: Bool, t: Float32, f: Float32) -> Float32:
    return t if b else f


@inline(.always)
def _selvi(b: Bool, t: Int32, f: Int32) -> Int32:
    return t if b else f


# ===-------------------------------------------------------------------===#
# Stage 1: one pass over the embedding matrix, fused 8x8 MMA Q.Emb^T, that
# folds each score into a per-query candidate list.
#
# q: MM x K fp16 tile padded to MM rows. `qsub` counts the 8-row query blocks
# per Emb pass.
# e: full N x K fp16 matrix on device.
# qrecip/renorm: fp32 reciprocal L2 norms, so a score is dot * renorm.
# Candidates are row-major [block*MM*k + m*k + j], distance 1 - score * qrecip.
# ===-------------------------------------------------------------------===#
def tc_apple_fused_knn_kernel[qsub: Int](
    q: Pointer[Scalar[DType.float16], MutUntrackedOrigin],
    e: Pointer[Scalar[DType.float16], MutUntrackedOrigin],
    qrecip: Pointer[Scalar[DType.float32], MutUntrackedOrigin],
    renorm: Pointer[Scalar[DType.float32], MutUntrackedOrigin],
    cand_dist: Pointer[Scalar[DType.float32], MutUntrackedOrigin],
    cand_id: Pointer[Scalar[DType.int64], MutUntrackedOrigin],
    n_rows_dp: Int64,
    K_dp: Int64,
    k_dp: Int64,
    nblocks_dp: Int64,
):
    var n_rows = Int(n_rows_dp)
    var K = Int(K_dp)
    var k = Int(k_dp)
    var nblocks = Int(nblocks_dp)
    var mm = qsub * AP_MMA  # query rows per tile (qsub is comptime)
    comptime if is_apple_gpu():
        var lane = Int(lane_id())
        # The lane's two fragment elements: (frow, fcol) and (frow, fcol+1).
        var frow = ((lane & 6) >> 1) + ((lane & 16) >> 2)
        var fcol = ((lane & 1) << 1) + ((lane & 8) >> 1)
        var pos = (lane & 1) + ((lane & 8) >> 2)

        # Per-query top-k lists: sd scores, si row ids, scnt length, score
        # descending then id ascending. Row m = qb*8+frow has one writer: the
        # lane with pos == qb&3 and frow == m&7.
        var sd = stack_allocation[
            qsub * AP_MMA * AP_K_CAP,
            Scalar[DType.float32],
            address_space = AddressSpace.SHARED,
        ]()
        var si = stack_allocation[
            qsub * AP_MMA * AP_K_CAP,
            Scalar[DType.int32],
            address_space = AddressSpace.SHARED,
        ]()
        var scnt = stack_allocation[
            qsub * AP_MMA,
            Scalar[DType.int32],
            address_space = AddressSpace.SHARED,
        ]()
        # Init the lists this lane owns: count 0, sentinels in every slot. The
        # insert rewrites all AP_K_CAP slots.
        var ci0 = lane
        while ci0 < mm:
            scnt[unsafe_offset=ci0] = 0
            ci0 += 32
        # ceil(qsub/4) rounds. The `qb < qsub` guard skips rounds past the tile.
        comptime for h0 in range((qsub + 3) >> 2):
            var qb0 = pos + 4 * h0
            if qb0 < qsub:
                var mi0 = (qb0 * AP_MMA + frow) * AP_K_CAP
                comptime for s0 in range(AP_K_CAP):
                    sd[unsafe_offset=mi0 + s0] = Float32(SENT_D)
                    si[unsafe_offset=mi0 + s0] = Int32(SENT_I)

        # Per-lane start offsets of each query block, hoisted out of the k-loop.
        var qoffs = Array[Int, qsub](fill=Int(0))
        comptime for qb0 in range(qsub):
            qoffs[qb0] = (qb0 * AP_MMA + frow) * K + fcol

        var nstride = nblocks * AP_MN
        var n0 = Int(block_idx.x) * AP_MN
        while n0 < n_rows:
            # --- MMA of this 8-row Emb chunk against all qsub query blocks.
            # B is transposed: N index n0+fcol+s, K coordinate frow. ---
            var acc = Array[SIMD[DType.float32, FRAG8], qsub](
                fill=SIMD[DType.float32, FRAG8](0)
            )
            var g0 = n0 + fcol
            var g1 = g0 + 1
            var ok0 = g0 < n_rows
            var ok1 = g1 < n_rows
            var ebase0 = e.unsafe_offset(g0 * K + frow)
            var ebase1 = e.unsafe_offset(g1 * K + frow)
            var b0 = Float16(0)
            var b1 = Float16(0)
            if ok0:
                b0 = ebase0[unsafe_offset=0]
            if ok1:
                b1 = ebase1[unsafe_offset=0]
            var ks = 0
            while ks < K:
                # Prefetch the B pair of the next k-step, hiding the load behind
                # MMA issue. A step past K clamps to `ks`.
                var kn = ks + AP_MMA
                if kn >= K:
                    kn = ks
                var nb0 = b0
                var nb1 = b1
                if ok0:
                    nb0 = ebase0[unsafe_offset=kn]
                if ok1:
                    nb1 = ebase1[unsafe_offset=kn]
                var bf = SIMD[DType.float16, FRAG8](b0, b1)
                b0 = nb0
                b1 = nb1
                comptime for qb in range(qsub):
                    var af = q.unsafe_offset(qoffs[qb] + ks).unsafe_load[width=FRAG8]()
                    acc[qb] = _mma8x8[DType.float16, DType.float16](af, bf, acc[qb])
                ks += AP_MMA

            # Six fp32 shuffles bring a row's 8 emb-column scores from lanes
            # l, l^1, l^8 and l^9 (same frow) to one lane. That lane alone
            # writes the list, so no barrier is needed.
            var nv = n_rows - n0
            if nv > AP_MMA:
                nv = AP_MMA
            var r0 = Float32(0)
            var r1 = Float32(0)
            if ok0:
                r0 = renorm[unsafe_offset=g0]
            if ok1:
                r1 = renorm[unsafe_offset=g1]
            comptime for qb in range(qsub):
                var own0 = acc[qb][0] * r0
                var own1 = acc[qb][1] * r1
                var v0 = SIMD[DType.float32, 1](own0)
                var v1 = SIMD[DType.float32, 1](own1)
                var s1 = shuffle_xor(v0, UInt32(1))[0]
                var s2 = shuffle_xor(v0, UInt32(8))[0]
                var s3 = shuffle_xor(v0, UInt32(9))[0]
                var s4 = shuffle_xor(v1, UInt32(1))[0]
                var s5 = shuffle_xor(v1, UInt32(8))[0]
                var s6 = shuffle_xor(v1, UInt32(9))[0]
                if pos == (qb & 3):
                    var m = qb * AP_MMA + frow
                    var off = m * AP_K_CAP
                    var cnt = Int(scnt[unsafe_offset=m])
                    var wd = Float32(SENT_D)
                    var wi = Int32(SENT_I)
                    if cnt >= k:
                        wd = sd[unsafe_offset=off + k - 1]
                        wi = si[unsafe_offset=off + k - 1]
                    var cds = SIMD[DType.float32, 8](own0, s1, s2, s3, own1, s4, s5, s6)
                    var cis = SIMD[DType.int32, 8](
                        Int32(n0 + fcol),
                        Int32(n0 + (fcol ^ 2)),
                        Int32(n0 + (fcol ^ 4)),
                        Int32(n0 + (fcol ^ 6)),
                        Int32(n0 + fcol + 1),
                        Int32(n0 + (fcol ^ 2) + 1),
                        Int32(n0 + (fcol ^ 4) + 1),
                        Int32(n0 + (fcol ^ 6) + 1),
                    )
                    var okm = cis.lt(SIMD[DType.int32, 8](Int32(n_rows)))
                    cds = okm.select(cds, SIMD[DType.float32, 8](Float32(SENT_D)))
                    cis = okm.select(cis, SIMD[DType.int32, 8](Int32(SENT_I)))
                    # Skip the insert when a full list outranks all 8 candidates.
                    var acc = cnt < k
                    if not acc:
                        comptime for j in range(8):
                            if (cds[j] > wd) or ((cds[j] == wd) and (cis[j] < wi)):
                                acc = True
                    if acc:
                        # Insert by compare-and-select: a candidate swaps with
                        # every slot it out-ranks. Out-of-range rows already
                        # carry sentinels.
                        var ld = Array[Float32, AP_K_CAP](fill=Float32(SENT_D))
                        var li = Array[Int32, AP_K_CAP](fill=Int32(SENT_I))
                        comptime for s in range(AP_K_CAP):
                            ld[s] = sd[unsafe_offset=off + s]
                            li[s] = si[unsafe_offset=off + s]
                        comptime for j in range(8):
                            var cd = cds[j]
                            var ci = cis[j]
                            comptime for s in range(AP_K_CAP):
                                var pd = ld[s]
                                var pi = li[s]
                                var beat = (cd > pd) or ((cd == pd) and (ci < pi))
                                ld[s] = _selv(beat, cd, pd)
                                li[s] = _selvi(beat, ci, pi)
                                cd = _selv(beat, pd, cd)
                                ci = _selvi(beat, pi, ci)
                        var newcnt = cnt + nv
                        if newcnt > k:
                            newcnt = k
                        comptime for s in range(AP_K_CAP):
                            var keep = s < newcnt
                            sd[unsafe_offset=off + s] = _selv(
                                keep, ld[s], Float32(SENT_D)
                            )
                            si[unsafe_offset=off + s] = _selvi(
                                keep, li[s], Int32(SENT_I)
                            )
                        cnt = newcnt
                    scnt[unsafe_offset=m] = Int32(cnt)
            n0 += nstride

        # emit: each lane writes its rows (qb = pos+4h), k candidates each, as
        # cosine distances.
        comptime for h in range((qsub + 3) >> 2):
            var qb = pos + 4 * h
            if qb < qsub:
                var m = qb * AP_MMA + frow
                var cnt = Int(scnt[unsafe_offset=m])
                var off = m * AP_K_CAP
                var qr = qrecip[unsafe_offset=m]
                var out_base = (Int(block_idx.x) * mm + m) * k
                for j in range(k):
                    if j < cnt:
                        cand_dist[unsafe_offset=out_base + j] = Float32(
                            1
                        ) - sd[unsafe_offset=off + j] * qr
                        cand_id[unsafe_offset=out_base + j] = Int64(
                            si[unsafe_offset=off + j]
                        )
                    else:
                        cand_dist[unsafe_offset=out_base + j] = Float32(3.0e38)
                        cand_id[unsafe_offset=out_base + j] = Int64(-1)


# ===-------------------------------------------------------------------===#
# Stage 2: reduce each query's nblocks*k candidates to its final k. One block
# per query, and the candidate layout matches stage 1's emit.
#   * Lane l scans the stride-32 stripe c = l, l+32, ... (coalesced reads) and
#     keeps its top-k in registers by (dist asc, id asc), skipping sentinels
#     (id < 0, dist 3e38). A global top-k item is beaten by fewer than k items
#     overall, so by fewer than k in its own stripe.
#   * Lane 0 merges the 32 stripe lists in threadgroup memory (4 KB) after a
#     barrier and writes the final k.
# Distances are cosine distances, so ascending is better.
# ===-------------------------------------------------------------------===#

# The ascending (distance, id) insert both merge phases use. A candidate is
# dropped only when it cannot out-rank a full list's last slot. Returns the
# new length.
@inline(.always)
def _insert_asc(
    mut dist: Array[Float32, AP_K_CAP],
    mut ids: Array[Int32, AP_K_CAP],
    mut count: Int,
    cd: Float32,
    cid: Int32,
    k: Int,
) -> Int:
    var accept = True
    if count >= k:
        if cd > dist[count - 1] or (
            (cd == dist[count - 1]) and (cid >= ids[count - 1])
        ):
            accept = False
    if accept:
        var pos = count if count < k else k - 1
        while pos > 0:
            if dist[pos - 1] > cd or (
                (dist[pos - 1] == cd) and (ids[pos - 1] > cid)
            ):
                dist[pos] = dist[pos - 1]
                ids[pos] = ids[pos - 1]
                pos -= 1
            else:
                break
        dist[pos] = cd
        ids[pos] = cid
        if count < k:
            count += 1
    return count

def tc_apple_merge_kernel(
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
    comptime if is_apple_gpu():
        # Stripe partials: lane l owns [l*AP_K_CAP, (l+1)*AP_K_CAP).
        var sd = stack_allocation[
            AP_K_CAP * 32, Scalar[DType.float32],
            address_space = AddressSpace.SHARED,
        ]()
        var si = stack_allocation[
            AP_K_CAP * 32, Scalar[DType.int32],
            address_space = AddressSpace.SHARED,
        ]()

        var lane = Int(lane_id())
        var mq = Int(block_idx.x)
        if mq >= Mq:
            return

        # --- phase 1: lane l reduces its stripe to a register top-k. ---
        var pd = Array[Float32, AP_K_CAP](fill=Float32(SENT_D))
        var pi = Array[Int32, AP_K_CAP](fill=Int32(SENT_I))
        var pcnt = 0
        var ncand = nblocks * k
        var c = lane
        while c < ncand:
            var idx = ((c // k) * Mq + mq) * k + (c % k)
            var cid64 = cand_id[unsafe_offset=idx]
            if cid64 >= 0:
                # Stripe ids stay int32: the matrix has under 2^31 rows.
                pcnt = _insert_asc(
                    pd, pi, pcnt, cand_dist[unsafe_offset=idx], Int32(cid64), k
                )
            c += 32

        # --- publish this lane's stripe top-k (sentinel-filled past pcnt). ---
        var po = lane * AP_K_CAP
        for j in range(AP_K_CAP):
            var keep = j < pcnt
            sd[unsafe_offset=po + j] = _selv(keep, pd[j], Float32(SENT_D))
            si[unsafe_offset=po + j] = _selvi(keep, pi[j], Int32(SENT_I))
        barrier()

        # --- phase 2: lane 0 merges the 32 stripe lists into the final k. ---
        if lane == 0:
            var fd = Array[Float32, AP_K_CAP](fill=Float32(SENT_D))
            var fi = Array[Int32, AP_K_CAP](fill=Int32(SENT_I))
            var fcnt = 0
            for e in range(32 * AP_K_CAP):
                var eid = si[unsafe_offset=e]
                if eid == Int32(SENT_I):
                    continue
                fcnt = _insert_asc(fd, fi, fcnt, sd[unsafe_offset=e], eid, k)

            for j in range(k):
                if j < fcnt:
                    out_dist[unsafe_offset=mq * k + j] = fd[j]
                    out_id[unsafe_offset=mq * k + j] = Int64(fi[j])
                else:
                    out_dist[unsafe_offset=mq * k + j] = Float32(3.0e38)
                    out_id[unsafe_offset=mq * k + j] = Int64(-1)


# renorm[row] = 1 / L2 norm of fp16 row `row` (0 for zero rows). One simdgroup
# per row, summing squares across lanes.
def _tc_apple_enorm_kernel(
    emb: Pointer[Scalar[DType.float16], MutUntrackedOrigin],
    renorm: Pointer[Scalar[DType.float32], MutUntrackedOrigin],
    n_rows_dp: Int64,
    K_dp: Int64,
):
    var n_rows = Int(n_rows_dp)
    var K = Int(K_dp)
    comptime if is_apple_gpu():
        var row = Int(block_idx.x)
        if row >= n_rows:
            return
        var lane = Int(lane_id())
        var part = stack_allocation[
            AP_THREADS, Scalar[DType.float32],
            address_space = AddressSpace.SHARED,
        ]()
        var base = row * K
        var na = Float32(0)
        var i = lane
        while i < K:
            var av = emb[unsafe_offset=base + i].cast[DType.float32]()
            na += av * av
            i += AP_THREADS
        part[unsafe_offset=lane] = na
        if lane == 0:
            var tot = Float32(0)
            for t in range(AP_THREADS):
                tot += part[unsafe_offset=t]
            var rt = sqrt(tot)
            renorm[unsafe_offset=row] = Float32(1) / rt if rt != 0 else Float32(0)


# One stage-1 launch. `qsub` is comptime, so a host branch picks the
# instantiation.
def _launch_apple_stage1[qsub: Int](
    ctx: DeviceContext,
    q: Pointer[Scalar[DType.float16], _],
    e: Pointer[Scalar[DType.float16], _],
    qrecip: Pointer[Scalar[DType.float32], _],
    renorm: Pointer[Scalar[DType.float32], _],
    cand_dist: Pointer[Scalar[DType.float32], _],
    cand_id: Pointer[Scalar[DType.int64], _],
    n_rows: Int,
    K: Int,
    k: Int,
    nblocks: Int,
) raises:
    comptime fk = tc_apple_fused_knn_kernel[qsub]
    ctx.enqueue_function[fk](
        q,
        e,
        qrecip,
        renorm,
        cand_dist,
        cand_id,
        Int64(n_rows),
        Int64(K),
        Int64(k),
        Int64(nblocks),
        grid_dim=nblocks,
        block_dim=AP_THREADS)


# ===-------------------------------------------------------------------===#
# Host driver (Apple cosine path). Builds and uploads the fp16 query tile and
# fp32 query reciprocal norms, then processes M in MM-chunks via stage 1 and
# stage 2 into the row-major M*k output. `renorm`/`renorm_ready` are the
# caller's per-pin norm cache.
# ===-------------------------------------------------------------------===#
def run_tc_knn_apple_batch(
    ctx: DeviceContext,
    emb16: DeviceBuffer[DType.float16],
    mut renorm: Optional[DeviceBuffer[DType.float32]],
    mut renorm_ready: Int,
    n_rows: Int,
    K: Int,
    qs: Pointer[Float32, ImmUntrackedOrigin],
    M: Int,
    k: Int,
    out_ids: Pointer[Int64, MutUntrackedOrigin],
    out_dists: Pointer[Float32, MutUntrackedOrigin],
) raises:
    comptime if default_accelerator().is_apple_gpu():
        # Pick one qsub tile height for this call based on batch size.
        var qsub = 16
        var mm = AP_MM
        var nblocks = AP_NBLOCKS
        if M <= 16:
            qsub = 2
            mm = 16
            nblocks = 4096
        elif M <= 32:
            qsub = 4
            mm = 32
            nblocks = 2048

        # fp16 query tile padded to a whole mm multiple, plus fp32 query norms.
        var ntile = ((M + mm - 1) // mm) * mm
        var qh16_mem = alloc(Layout[Float16](count=ntile * K)).into_managed()
        var qh16 = qh16_mem.unsafe_ptr().unsafe_origin_cast[MutUntrackedOrigin]()
        var qrecip_h_mem = alloc(Layout[Float32](count=ntile)).into_managed()
        var qrecip_h = qrecip_h_mem.unsafe_ptr().unsafe_origin_cast[MutUntrackedOrigin]()
        for i in range(ntile * K):
            qh16[unsafe_offset=i] = Float16(0)  # the rows past M stay zero
        for m in range(ntile):
            qrecip_h[unsafe_offset=m] = Float32(0)  # dropped by the qcount guard
        for m in range(M):
            var qoff = m * K
            var s = Float32(0)
            for i in range(K):
                var v = qs[unsafe_offset=qoff + i]
                qh16[unsafe_offset=qoff + i] = v.cast[DType.float16]()
                s += v * v
            var rq = sqrt(s)
            qrecip_h[unsafe_offset=m] = Float32(1) / rq if rq != 0 else Float32(0)

        var qs_dev = ctx.enqueue_create_buffer[DType.float16](ntile * K)
        var qrecip_dev = ctx.enqueue_create_buffer[DType.float32](ntile)
        ctx.synchronize()
        ctx.enqueue_copy(
            qs_dev,
            Pointer[Float16, ImmUntrackedOrigin](
                unsafe_from_address=Int(qh16)
            ),
        )
        ctx.enqueue_copy(
            qrecip_dev,
            Pointer[Float32, ImmUntrackedOrigin](
                unsafe_from_address=Int(qrecip_h)
            ),
        )

        # Compute reciprocal row norms once per pin.
        var renorm_fresh = renorm_ready == 0
        if renorm_fresh:
            renorm = ctx.enqueue_create_buffer[DType.float32](n_rows)
            renorm_ready = 1
        var renorm_ptr = renorm.value().unsafe_ptr().unsafe_mut_cast[True]()
        if renorm_fresh:
            ctx.enqueue_function[_tc_apple_enorm_kernel](
                emb16.unsafe_ptr().unsafe_mut_cast[True](),
                renorm_ptr,
                Int64(n_rows),
                Int64(K),
                grid_dim=n_rows,
                block_dim=AP_THREADS)
            ctx.synchronize()

        var cand_cap = nblocks * mm * k
        var cand_dist_dev = ctx.enqueue_create_buffer[DType.float32](cand_cap)
        var cand_id_dev = ctx.enqueue_create_buffer[DType.int64](cand_cap)
        var merged_dist_dev = ctx.enqueue_create_buffer[DType.float32](
            mm * k
        )
        var merged_id_dev = ctx.enqueue_create_buffer[DType.int64](mm * k)
        var merged_dist_h_mem = alloc(Layout[Float32](count=mm * k)).into_managed()
        var merged_dist_h = merged_dist_h_mem.unsafe_ptr()
        var merged_id_h_mem = alloc(Layout[Int64](count=mm * k)).into_managed()
        var merged_id_h = merged_id_h_mem.unsafe_ptr()
        ctx.synchronize()

        var emb_ptr = emb16.unsafe_ptr().unsafe_mut_cast[True]()
        var cand_dist_ptr = cand_dist_dev.unsafe_ptr().unsafe_mut_cast[True]()
        var cand_id_ptr = cand_id_dev.unsafe_ptr().unsafe_mut_cast[True]()

        var q0 = 0
        while q0 < M:
            var qcount = mm
            if q0 + qcount > M:
                qcount = M - q0

            var qoff = q0 * K
            var q_ptr = qs_dev.unsafe_ptr().unsafe_offset(qoff).unsafe_mut_cast[True]()
            var qnorm_ptr = qrecip_dev.unsafe_ptr().unsafe_offset(q0).unsafe_mut_cast[True]()

            if qsub == 2:
                _launch_apple_stage1[2](
                    ctx, q_ptr, emb_ptr, qnorm_ptr, renorm_ptr, cand_dist_ptr,
                    cand_id_ptr, n_rows, K, k, nblocks)
            elif qsub == 4:
                _launch_apple_stage1[4](
                    ctx, q_ptr, emb_ptr, qnorm_ptr, renorm_ptr, cand_dist_ptr,
                    cand_id_ptr, n_rows, K, k, nblocks)
            else:
                _launch_apple_stage1[16](
                    ctx, q_ptr, emb_ptr, qnorm_ptr, renorm_ptr, cand_dist_ptr,
                    cand_id_ptr, n_rows, K, k, nblocks)
            ctx.enqueue_function[tc_apple_merge_kernel](
                cand_dist_ptr,
                cand_id_ptr,
                merged_dist_dev.unsafe_ptr().unsafe_mut_cast[True](),
                merged_id_dev.unsafe_ptr().unsafe_mut_cast[True](),
                Int64(mm),
                Int64(nblocks),
                Int64(k),
                grid_dim=mm,
                block_dim=AP_THREADS)
            ctx.enqueue_copy(merged_dist_h, merged_dist_dev)
            ctx.enqueue_copy(merged_id_h, merged_id_dev)
            ctx.synchronize()

            # Rows 0..qcount of the merged tile are one contiguous k-wide block.
            var nmerge = qcount * k
            unsafe_memcpy(dest=out_ids.unsafe_offset(q0 * k), src=merged_id_h,
                          count=nmerge)
            unsafe_memcpy(dest=out_dists.unsafe_offset(q0 * k),
                          src=merged_dist_h, count=nmerge)
            q0 += mm

        deinit(qh16_mem^)
        deinit(qrecip_h_mem^)
        deinit(merged_dist_h_mem^)
        deinit(merged_id_h_mem^)
