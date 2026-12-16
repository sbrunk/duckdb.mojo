#!/usr/bin/env python3
"""Build self-contained static Mojo DuckDB extensions (CPU and GPU).

Compiles Mojo sources with `--emit object` using portable target flags and links
them against a prebuilt `libmojo_gpu_rt.a` static archive (from modular/modular),
hiding all bundled runtime symbols so only the DuckDB entrypoint is exported.

Usage:
    # Build a Mojo V2 C API extension (CPU or GPU):
    python3 scripts/build_static_extension.py v2 \
        --name demo_mojo \
        --src extensions/demo-extension/src/demo_mojo_extension.mojo \
        --static-rt /path/to/libmojo_gpu_rt.a \
        --out dist/demo_mojo.duckdb_extension \
        --gpu

    # Build the full mojo_gpu_operator (CPP ABI) extension:
    python3 scripts/build_static_extension.py gpu-operator \
        --static-rt /path/to/libmojo_gpu_rt.a \
        --duckdb-include "$CONDA_PREFIX/include" \
        --out dist/mojo_gpu_operator.duckdb_extension
"""

import argparse
import os
import platform
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

TC_SHIM_C = """#include <stdlib.h>

void *tc_memalign(size_t alignment, size_t size) {
    if (alignment < sizeof(void *)) alignment = sizeof(void *);
    void *ptr = NULL;
    if (posix_memalign(&ptr, alignment, size) != 0) return NULL;
    return ptr;
}

void tc_free(void *ptr) {
    free(ptr);
}
"""

MAC_FRAMEWORKS = [
    "-framework", "Metal",
    "-framework", "Foundation",
    "-framework", "CoreFoundation",
    "-framework", "IOKit",
    "-framework", "CoreGraphics",
    "-lobjc", "-lz", "-lm",
]


def run(cmd: list[str], **kwargs) -> None:
    print("+", " ".join(cmd), flush=True)
    subprocess.run(cmd, check=True, **kwargs)


def detect_os() -> str:
    s = platform.system().lower()
    if s == "darwin":
        return "macos"
    if s == "linux":
        return "linux"
    sys.exit(f"Unsupported OS: {s}")


def mojo_portable_flags(
    os_name: str,
    *,
    gpu: bool,
    macos_min: str,
    linux_cpu: str,
    cuda_arch: str,
    metal_arch: str,
) -> list[str]:
    if os_name == "macos":
        # macOS 14 -> darwin23.0.0 (darwin major = macOS major + 9).
        major = int(macos_min.split(".")[0])
        flags = [
            "--target-cpu", "apple-m1",
            "--target-triple", f"arm64-apple-darwin{major + 9}.0.0",
        ]
        if gpu:
            flags += ["--target-accelerator", metal_arch]
        return flags
    flags = ["--target-cpu", linux_cpu]
    if gpu:
        flags += ["--target-accelerator", cuda_arch]
    return flags


def pick_system_cc(os_name: str) -> tuple[str, str, str]:
    """Return (cc, cxx, strip) preferring system compilers on Linux to avoid conda RPATHs."""
    if os_name == "macos":
        return "clang", "clang++", "strip"
    cc = "/usr/bin/gcc" if Path("/usr/bin/gcc").exists() else (shutil.which("gcc") or "gcc")
    cxx = "/usr/bin/g++" if Path("/usr/bin/g++").exists() else (shutil.which("g++") or "g++")
    strip_bin = "/usr/bin/strip" if Path("/usr/bin/strip").exists() else (shutil.which("strip") or "strip")
    return cc, cxx, strip_bin


def verify_linkage(ext_path: Path, os_name: str, *, allow_libstdcxx: bool, allow_rpath: bool = False) -> None:
    forbidden = ["KGEN", "AsyncRT", "MSupport", "pixi", "conda"]
    if os_name == "linux" and not allow_libstdcxx:
        forbidden.append("libstdc++")

    if os_name == "macos":
        out = subprocess.check_output(["otool", "-L", str(ext_path)], text=True)
        print(out.strip())
        for tok in forbidden:
            if tok in out:
                sys.exit(f"ERROR: forbidden dynamic dependency matching {tok!r} in {ext_path}")
    else:
        dyn = subprocess.check_output(["readelf", "-d", str(ext_path)], text=True)
        needed = [line.strip() for line in dyn.splitlines() if "(NEEDED)" in line]
        print("\n".join(needed))
        needed_str = "\n".join(needed)
        for tok in forbidden:
            if tok in needed_str:
                sys.exit(f"ERROR: forbidden dynamic dependency matching {tok!r} in {ext_path}")
        if not allow_rpath and ("RPATH" in dyn or "RUNPATH" in dyn):
            sys.exit(f"ERROR: unexpected RPATH/RUNPATH in {ext_path}")


def append_footer(
    ext_path: Path,
    *,
    abi_type: str,
    duckdb_version: str,
    ext_version: str,
) -> None:
    cmd = [
        sys.executable,
        str(ROOT / "scripts/append_extension_metadata.py"),
        str(ext_path),
        "--abi-type", abi_type,
        "--duckdb-version", duckdb_version,
    ]
    if ext_version:
        cmd += ["--extension-version", ext_version]
    run(cmd)


def cmd_v2(args: argparse.Namespace) -> None:
    os_name = detect_os()
    cc, cxx, strip_bin = pick_system_cc(os_name)
    out_path = Path(args.out).resolve()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    rt_path = Path(args.static_rt).resolve()
    if not rt_path.is_file():
        sys.exit(f"Static runtime archive not found: {rt_path}")

    entrypoint = f"{args.name}_init_c_api_v2"
    flags = mojo_portable_flags(
        os_name,
        gpu=args.gpu,
        macos_min=args.macos_min,
        linux_cpu=args.linux_cpu,
        cuda_arch=args.cuda_arch,
        metal_arch=args.metal_arch,
    )

    with tempfile.TemporaryDirectory(prefix="mojo_static_ext_") as tmp:
        t = Path(tmp)
        ext_o = t / f"{args.name}.o"
        tc_c = t / "tc_shim.c"
        tc_o = t / "tc_shim.o"
        tc_c.write_text(TC_SHIM_C)

        run(["mojo", "build", "--emit", "object", *flags, str(Path(args.src).resolve()), "-o", str(ext_o)])

        if os_name == "macos":
            exp = t / "exports.txt"
            exp.write_text(f"_{entrypoint}\n")
            run([cc, "-O2", "-fPIC", f"-mmacosx-version-min={args.macos_min}", "-c", str(tc_c), "-o", str(tc_o)])
            run([
                cxx, "-shared", f"-mmacosx-version-min={args.macos_min}",
                "-Wl,-dead_strip", f"-Wl,-exported_symbols_list,{exp}",
                str(ext_o), str(tc_o), str(rt_path), *MAC_FRAMEWORKS,
                "-o", str(out_path),
            ])
            run([strip_bin, "-x", str(out_path)])
        else:
            vmap = t / "exports.map"
            vmap.write_text(f"{{ global: {entrypoint}; local: *; }};\n")
            run([cc, "-O2", "-fPIC", "-c", str(tc_c), "-o", str(tc_o)])
            run([
                cxx, "-shared", "-static-libstdc++", "-static-libgcc",
                "-Wl,--gc-sections", "-Wl,--exclude-libs,ALL", f"-Wl,--version-script={vmap}",
                str(ext_o), str(tc_o), str(rt_path),
                "-lpthread", "-ldl", "-lm", "-lrt",
                "-o", str(out_path),
            ])
            run([strip_bin, "--strip-unneeded", str(out_path)])

    verify_linkage(out_path, os_name, allow_libstdcxx=False, allow_rpath=args.allow_rpath)
    append_footer(
        out_path,
        abi_type="C_STRUCT_UNSTABLE",
        duckdb_version=args.duckdb_version,
        ext_version=args.extension_version,
    )


def cmd_gpu_operator(args: argparse.Namespace) -> None:
    os_name = detect_os()
    cc, cxx, strip_bin = pick_system_cc(os_name)
    out_path = Path(args.out).resolve()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    rt_path = Path(args.static_rt).resolve()
    if not rt_path.is_file():
        sys.exit(f"Static runtime archive not found: {rt_path}")

    duckdb_inc = args.duckdb_include or os.environ.get("DUCKDB_INCLUDE")
    if not duckdb_inc:
        conda_prefix = os.environ.get("CONDA_PREFIX")
        if conda_prefix:
            duckdb_inc = str(Path(conda_prefix) / "include")
    if not duckdb_inc or not Path(duckdb_inc).is_dir():
        sys.exit("Pass --duckdb-include or set DUCKDB_INCLUDE / CONDA_PREFIX")

    gpu_dir = ROOT / "extensions/mojo-gpu-operator/src"
    ovr_dir = ROOT / "extensions/mojo-kernel-overrides/src"

    cpu_flags = mojo_portable_flags(
        os_name, gpu=False, macos_min=args.macos_min,
        linux_cpu=args.linux_cpu, cuda_arch=args.cuda_arch, metal_arch=args.metal_arch,
    )
    gpu_flags = mojo_portable_flags(
        os_name, gpu=True, macos_min=args.macos_min,
        linux_cpu=args.linux_cpu, cuda_arch=args.cuda_arch, metal_arch=args.metal_arch,
    )

    with tempfile.TemporaryDirectory(prefix="mojo_gpu_op_static_") as tmp:
        t = Path(tmp)
        gpu_o = t / "gpu_kernels.o"
        ovr_o = t / "overrides_capi.o"
        tc_c = t / "tc_shim.c"
        tc_o = t / "tc_shim.o"
        tc_c.write_text(TC_SHIM_C)

        run(["mojo", "build", "--emit", "object", *gpu_flags, str(gpu_dir / "gpu_kernels.mojo"), "-o", str(gpu_o)])
        run(["mojo", "build", "--emit", "object", *cpu_flags, str(ovr_dir / "capi_shim.mojo"), "-o", str(ovr_o)])

        exports = ["mojo_gpu_operator_duckdb_cpp_init", "mojo_gpu_operator_version"]

        if os_name == "macos":
            exp = t / "exports.txt"
            exp.write_text("".join(f"_{s}\n" for s in exports))
            run([cc, "-O2", "-fPIC", f"-mmacosx-version-min={args.macos_min}", "-c", str(tc_c), "-o", str(tc_o)])
            run([
                cxx, "-std=c++17", "-O2", "-fPIC", "-shared",
                f"-mmacosx-version-min={args.macos_min}",
                "-undefined", "dynamic_lookup",
                "-Wl,-dead_strip", f"-Wl,-exported_symbols_list,{exp}",
                str(gpu_dir / "gpu_operator.cpp"),
                str(ovr_dir / "mojo_overrides.cpp"),
                str(gpu_o), str(ovr_o), str(tc_o), str(rt_path),
                "-I", duckdb_inc, *MAC_FRAMEWORKS,
                "-o", str(out_path),
            ])
            run([strip_bin, "-x", str(out_path)])
        else:
            vmap = t / "exports.map"
            vmap.write_text("{ global: " + "; ".join(exports) + "; local: *; };\n")
            run([cc, "-O2", "-fPIC", "-c", str(tc_c), "-o", str(tc_o)])
            # Keep dynamic libstdc++ for CPP ABI compatibility with host libduckdb.
            run([
                cxx, "-std=c++17", "-O2", "-fPIC", "-shared",
                "-Wl,--allow-shlib-undefined",
                "-Wl,--gc-sections", "-Wl,--exclude-libs,ALL", f"-Wl,--version-script={vmap}",
                str(gpu_dir / "gpu_operator.cpp"),
                str(ovr_dir / "mojo_overrides.cpp"),
                str(gpu_o), str(ovr_o), str(tc_o), str(rt_path),
                "-I", duckdb_inc,
                "-lpthread", "-ldl", "-lm", "-lrt",
                "-o", str(out_path),
            ])
            run([strip_bin, "--strip-unneeded", str(out_path)])

    verify_linkage(out_path, os_name, allow_libstdcxx=True, allow_rpath=args.allow_rpath)
    append_footer(
        out_path,
        abi_type="CPP",
        duckdb_version=args.duckdb_version,
        ext_version=args.extension_version,
    )


def add_common_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--static-rt", required=True, help="Path to libmojo_gpu_rt.a")
    p.add_argument("--out", required=True, help="Output .duckdb_extension path")
    p.add_argument("--duckdb-version", default="v2.0.1", help="DuckDB version for metadata footer")
    p.add_argument("--extension-version", default="", help="Extension version string")
    p.add_argument("--macos-min", default="14.0", help="Minimum macOS version (default: 14.0)")
    p.add_argument("--linux-cpu", default="x86-64-v3", help="Linux target CPU (default: x86-64-v3)")
    p.add_argument("--cuda-arch", default="nvidia:sm_80", help="Linux CUDA target accelerator (default: nvidia:sm_80)")
    p.add_argument("--metal-arch", default="apple-m1", help="macOS Metal target accelerator (default: apple-m1)")
    p.add_argument("--allow-rpath", action="store_true", help="Allow RPATH/RUNPATH on Linux (for local NixOS builds)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Build self-contained static Mojo DuckDB extensions")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_v2 = sub.add_parser("v2", help="Build a Mojo V2 C API extension")
    p_v2.add_argument("--name", required=True, help="Extension stem (entrypoint: <name>_init_c_api_v2)")
    p_v2.add_argument("--src", required=True, help="Mojo source file")
    p_v2.add_argument("--gpu", action="store_true", help="Pass portable GPU --target-accelerator flag")
    add_common_args(p_v2)
    p_v2.set_defaults(func=cmd_v2)

    p_gpu = sub.add_parser("gpu-operator", help="Build the full mojo_gpu_operator CPP-ABI extension")
    p_gpu.add_argument("--duckdb-include", default=None, help="DuckDB C++ headers directory")
    add_common_args(p_gpu)
    p_gpu.set_defaults(func=cmd_gpu_operator)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
