# Packaging and publishing

`pixi build` builds a conda package of the bindings from the `[package]` block
and the `pixi-build-mojo` backend in `pixi.toml`. Pixi infers the build steps, so
no recipe is needed. Use it for local builds and when another Pixi workspace
consumes duckdb.mojo as a source dependency:

```shell
pixi build -o dist      # writes dist/duckdb-mojo-<version>-<build>.conda
```

The package writes the Mojo sources under `lib/mojo/duckdb/`. A single build
covers every platform (`noarch`). The compiler compiles them in the target
environment during installation.

The sub-packages in `extensions/` build through the `pixi-build-rattler-build`
backend instead (rattler-build on their own `recipe.yaml`, via `pixi build`).
That path does not publish the bindings.

## Published extensions

Extensions are published at `duckdb.brunk.io`:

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

- `v0.2.0`: package version. Bump `[workspace] version` in `pixi.toml` and tag
  the same version; `scripts/check_version_pins.py` fails if the tag doesn't match.
  The publish workflow sets the version from the tag.
- `ext-0.2.0`: extension version. The workflow reads this tag and writes the
  version into the extension footer. Branch builds use `0.0.0-<commit>`.
- `mojo-runtime-1.3.0`: prebuilt `libmojo_gpu_rt.a` used by the GPU extension.

Pushing the `v*` tag runs `.github/workflows/publish.yml`: it builds the package
into a local channel, installs the built artifact from there and runs
`packaging/smoke_test.mojo`, then uploads to Mojo Forge.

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
