# Packaging and publishing

Both of these build a conda package of the bindings. Keep their pins in sync
(see `updating-deps.md`):

- `pixi build`: uses the `[package]` block and the `pixi-build-mojo` backend
  in `pixi.toml`. Pixi infers the build steps, so no recipe is needed. Use it
  for local builds and when another Pixi workspace consumes duckdb.mojo as a
  source dependency.
- `conda.recipe/recipe.yaml` (rattler-build): the explicit recipe. Submit it
  to the
  [modular-community](https://github.com/modular/modular-community) channel.
  Their CI runs `rattler-build` on it. `mojo-compiler` is pinned exactly in
  `run`: a precompiled `.mojoc` only loads under the compiler that built it,
  and `pin_compatible` would accept a newer one. `libduckdb` is a `run`
  dependency because the bindings `dlopen` it. `emberserde` is a `host` and
  `run` dependency: the build precompiles against it and user code links it.

Check a release locally with `conda.recipe/recipe.local.yaml`. It builds from
the working tree instead of a pushed git SHA:

```shell
rattler-build build --recipe conda.recipe/recipe.local.yaml -c conda-forge \
  -c https://conda.modular.com/max -c https://repo.prefix.dev/modular-community
```

A successful build runs the package test and writes the `.conda`
under `output/<platform>/`. Before submitting, set `source.rev` in
`recipe.yaml` to the full release commit SHA.

The sub-packages in `extensions/` build through the `pixi-build-rattler-build`
backend instead (rattler-build on their own `recipe.yaml`, via `pixi build`).
That path does not publish `duckdb-mojo`.

## Published extensions

Two extensions are published at `duckdb.brunk.io`:

- `demo_mojo` registers `mojo_add_numbers`.
- `mojo_gpu_knn` registers `mojo_gpu_pin`, `mojo_gpu_knn` and
  `mojo_gpu_knn_batch` for GPU cosine distance. See
  [`examples/gpu_knn.mojo`](../examples/gpu_knn.mojo).

DuckDB reads the signing keys from `https://duckdb.brunk.io/.well-known/duckdb-extension-repo.json`,
and checks extensions against them. The `CREATE EXTENSION REPOSITORY` statement prints the key fingerprints.

Host registration requires DuckDB 2.0.1. Official DuckDB builds autoload `httpfs`.
The conda-forge build does not autoload it, so run `INSTALL AND LOAD httpfs;`
first. URL installs skip repository registration and require
`allow_unsigned_extensions`, as in `INSTALL demo_mojo FROM 'https://duckdb.brunk.io'`.

## Release flow

Release tags:

- `v0.2.0`: package version. Update it in `pixi.toml` and both files in
  `conda.recipe/`. CI checks that the versions match and that tags use the
  same version.
- `ext-0.2.0`: extension version. The workflow reads this tag and writes the
  version into the extension footer. Branch builds use `0.0.0-<commit>`.
- `mojo-runtime-1.3.0`: prebuilt `libmojo_gpu_rt.a` used by the GPU extension.

DuckDB loads extensions from `<duckdb version>/<platform>/` at the repository
URL. The path does not include the extension version. The version is stored in
the built file's footer and reported by `duckdb_extensions()`. Bump it when
extension sources, the runtime archive, or DuckDB changes.

Merge to `main`, then create and push both tags:

```shell
git tag v0.2.0 && git push origin v0.2.0
git tag ext-0.2.0 && git push origin ext-0.2.0
```

An `ext-*` push starts a build only if the tagged commit matches the path
filter. Otherwise, start it manually:

```shell
gh workflow run build-extensions.yml --ref main -f extension_version=0.2.0
```

Untagged builds are published as `0.0.0-<commit>`.

After the build passes on both platforms, get the run ID from the run URL and
publish it:

```shell
gh run list --workflow="Build DuckDB Extensions" --limit 3 \
  --json databaseId,headSha,status,conclusion
gh workflow run publish-extensions.yml --ref main \
  -f build_run_id=<run id> -f duckdb_version=v2.0.1
```

Publish signs and deploys that run's extensions to `duckdb.brunk.io`. If it
fails, dispatch it again. Re-running the job adds a second `github-pages`
artifact, and deployment rejects it.
