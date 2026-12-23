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

## Release flow

Release tags:

- `v0.2.0`: package version. Update it in `pixi.toml` and both files in
  `conda.recipe/`. CI checks that the versions match and that tags use the
  same version.
- `ext-0.2.0`: extension version. The workflow reads this tag and writes the
  version into the extension footer. Branch builds use `0.0.0-<commit>`.
- `mojo-runtime-1.3.0`: prebuilt `libmojo_gpu_rt.a` used by the GPU extension.

DuckDB selects extensions by version and platform. The extension number appears
only in `repo-meta`. Bump it when extension sources, the runtime archive, or
DuckDB changes.

To publish, merge to `main`, then create the `v<version>` and `ext-<version>`
tags. Wait for the extension build to pass on both platforms, then run
`publish-extensions.yml` with that run ID. If the path filter prevents the tag
push from triggering the build, dispatch the workflow and set
`extension_version`.
