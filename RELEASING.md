# Releasing

Fuzz, soak, and release steps for omq.rs. Build, test, and CI notes live in
[DEVELOPMENT.md](DEVELOPMENT.md).

## Fuzz Tests

The hand-rolled fuzz suites are off by default. Enable with the `fuzz`
feature. Set `OMQ_FUZZ_ITERS=<n>` and `OMQ_FUZZ_SEED=<u64>` for long or
reproducible runs.

`OMQ_FUZZ_ITERS` counts a different unit per target, so one value
cannot serve both. A `fuzz_parsers` iteration is a buffer parse
(default 10M, ~7s per 1M); a `fuzz_socket_actions` iteration drives a
live socket (default 200, ~90ms each). Setting it globally silently
turns the socket suite into an hours-long run.

```sh
cargo test -p omq-tokio --features fuzz
OMQ_FUZZ_ITERS=500000000 cargo test -p omq-tokio --features fuzz --release -- --nocapture
```

## Soak Tests

Soak tests cover peer churn, reconnect storms, reconnect all types,
PUB/SUB churn, ROUTER/DEALER churn, HWM reconnect, WebSocket
throughput, WebSocket reconnect, large-message throughput, compression
with lz4/zstd, PLAIN, CURVE, multi-socket, inproc cross-thread,
cancel safety, and driver control responsiveness under stalled writes.
`omq_soak_network_byte_limit` checks shared byte budgets on 1/2/4 IO lanes,
mixed transports, canceled sends, shutdown, and heap/FD stability.
It accepts `OMQ_SOAK_START_EPOCH` to replay a later phase with the same seed.

Set duration with `OMQ_SOAK_DURATION_SECS` (default 600s). `Context::new()`
uses one dedicated background IO thread. `OMQ_IO_THREADS=N` selects N
dedicated IO threads; `Context::current()` is the explicit current-thread
Tokio integration mode.

```sh
FEATURES="soak lz4 zstd plain curve ws"
cargo test -p omq-tokio --features "$FEATURES" --release --no-run
OMQ_SOAK_DURATION_SECS=600 cargo test -p omq-tokio \
  --features "$FEATURES" --release --test omq_soak_peer_churn -- --nocapture
```

The explicit QUIC soaks run for 10, 30, and 60 minutes by default. They
check payload integrity, reconnect after listener replacement, and delivery
to a live subscriber while another subscriber remains backed up. Run them
serially; unset `OMQ_SOAK_DURATION_SECS` for the full durations:

```sh
env -u OMQ_SOAK_DURATION_SECS cargo test -p omq-tokio \
  --features 'soak quic' --release --test omq_soak_quic_long \
  -- --ignored --test-threads=1 --nocapture
```

For a short harness check, set `OMQ_SOAK_DURATION_SECS=5`. These tests are
ignored by default so the ordinary soak suite does not gain 100 minutes.

### Iroh Reliability Soak

The ignored Iroh reliability soak defaults to six hours. It rotates core
patterns, churns real QUIC connections, forces pipeline backpressure and checks
multipart ordering and ownership cleanup. On Linux it also checks descriptor
and RSS growth after warmup. Use a short duration only to check the harness.

```sh
OMQ_SOAK_DURATION_SECS=21600 cargo test -p omq-tokio --features iroh --lib \
  sustained_network_churn_preserves_multipart_and_releases_owners \
  -- --ignored --nocapture --test-threads=1
```

### pyomq Soak Tests

```sh
cd bindings/pyomq
maturin develop --release
OMQ_SOAK_DURATION_SECS=120 python3 -m pytest tests/soak/ -v --tb=short
```

### OMQ.go Soak Tests

```sh
bindings/go/scripts/soak.sh
OMQ_GO_SOAK_DURATIONS="300 600 1800 3600" OMQ_GO_SOAK_WORKERS=12 \
  bindings/go/scripts/soak.sh
```


## Automation

`release-plz` runs on every push to `main`
(`.github/workflows/release-plz.yml`). It opens or updates a release PR,
creates annotated tags after merge, publishes to crates.io, and creates
GitHub releases. Configuration lives in `release-plz.toml`.

When release-plz releases `omq-libzmq`, it calls
`.github/workflows/release-libzmq.yml`, which attaches prebuilt
`libomq_zmq` libraries, `zmq.h`, and `SHA256SUMS` to that GitHub release.
To retry or backfill a release, dispatch it with the tag:

```sh
gh workflow run release-libzmq.yml --repo paddor/omq.rs -f tag=omq-libzmq-v0.11.0
```

## Steps

1. **Review the release-plz PR.** Verify semver bumps. A minor `omq-proto`
   bump needs minor bumps of `omq-shm`, `omq-tokio`, and `omq-libzmq`, not
   release-plz's patch: their APIs expose `omq-proto` types.

2. **Start a full CI run.** PRs skip macOS and old language versions. Run
   them on `main` now, so their failures show before the binding releases:

   ```sh
   gh workflow run ci.yml --repo paddor/omq.rs --ref main
   ```

3. **Curate on the release-plz branch.** Push one commit to that branch.
   Changelogs added after the merge miss crates.io, and a bot-opened PR runs
   no CI until someone pushes to it.
   - For each bumped crate, insert a new `## [x.y.z] - DATE` section below
     `## [Unreleased]`. Never modify existing versioned sections.
   - Bump `omq-tokio` in `examples/zguide/*/Cargo.toml`.
   - On a minor `omq-proto` or `omq-tokio` bump, raise their crates.io
     requirements in `bindings/go/native`, `bindings/ruby/ext/omq_rs_native`,
     and `bindings/beam/native`. Otherwise the workspace path patch goes
     unused (`[[patch.unused]]` in `bindings/ruby/Cargo.lock`).
   - Refresh the tracked lockfiles. This changes only path crate versions:

     ```sh
     for lock in $(git ls-files '*Cargo.lock'); do
       (cd "$(dirname "$lock")" && cargo metadata --format-version 1 >/dev/null)
     done
     ```

4. **Squash-merge the release PR** with a title that names the versions.
   release-plz tags and publishes to crates.io and attaches the omq-libzmq
   libraries.

5. **Bindings** if changed: prepare all binding releases on one PR once
   crates.io lists the crates and the omq-libzmq release has its libraries
   (OMQ.dart pins them). Merge it, then tag from the merged `main` commit.
   Do not tag before the release PR is merged.

## Binding Releases

What each release changes, besides its `CHANGELOG.md` entry (OMQ.php has
none). Paths are relative to the binding's directory; the sections below
have the details.

| Binding | Bump | Tag | Publish |
| --- | --- | --- | --- |
| pyomq | `Cargo.toml`, `pyproject.toml`, `Cargo.lock` | `pyomq-vX.Y.Z` | workflow, PyPI |
| omq-rs | `lib/omq/rs/version.rb`, `ext/omq_rs_native/Cargo.toml`, `Cargo.lock`, `Gemfile.lock` | `ruby-vX.Y.Z` | workflow, RubyGems |
| OMQ.java | - | `omq-java-vX.Y.Z` | workflow, Maven Central |
| OMQ.go | - | `bindings/go/vX.Y.Z` | the tag |
| OMQ.node | `Cargo.toml`, `Cargo.lock`, `package.json`, `package-lock.json`, `npm/*/package.json` | `omq-node-vX.Y.Z` | workflow, npm |
| OMQ.Net | `Omq.Net.csproj` | `omq-dotnet-vX.Y.Z` | workflow, NuGet |
| OMQ.lua | new `omq-X.Y.Z-1.rockspec` | `omq-lua-vX.Y.Z` | `luarocks upload` |
| omq (BEAM) | `native/Cargo.toml`, `src/omq.app.src` | - | `rebar3 hex publish` |
| OMQ.zig | `build.zig.zon` | `omq-zig-vX.Y.Z` | the tag |
| OMQ.dart | `pubspec.yaml`, `lib/src/hook/libomq_zmq.dart` | `omq-dart-vX.Y.Z` | workflow, pub.dev |
| OMQ.php | `native/Cargo.toml`, `native/Cargo.lock` | `X.Y.Z` in `paddor/omq-binding.php` | `export_pie.rb`, workflow |

Push binding tags one at a time with `push.followTags` disabled. GitHub does
not create push events when one push creates more than three tags, and a local
`push.followTags=true` setting can silently add other annotated tags:

```sh
while read -r tag msg; do
  git tag -a "$tag" -m "$msg" MERGE_COMMIT
  git -c push.followTags=false push origin "refs/tags/$tag"
done <<'EOF'
pyomq-v0.28.1 pyomq 0.28.1
omq-node-v0.3.1 OMQ.node 0.3.1
EOF
```

For workflow-backed releases, find and watch the run created for the tag.
Do the LuaRocks, Hex, and PIE releases while the workflows run.

```sh
gh run list --repo paddor/omq.rs --workflow WORKFLOW --branch TAG --limit 1
gh run watch RUN_ID --repo paddor/omq.rs --exit-status
```

`pyomq` publishes to PyPI from `.github/workflows/release-pyomq.yml`.
Prepare a release by bumping `bindings/pyomq/Cargo.toml` and
`bindings/pyomq/pyproject.toml`, running `cargo update -p pyomq` inside
`bindings/pyomq`, and adding a `bindings/pyomq/CHANGELOG.md` entry. After
the PR is merged, push a tag:

```sh
git tag -a pyomq-v0.21.0 -m "pyomq 0.21.0"
git -c push.followTags=false push origin pyomq-v0.21.0
```

If a wheel build fails before publication, fix the workflow on a PR, merge it,
then dispatch `release-pyomq.yml` from `main` to retry the version in
`pyproject.toml`. Keep the original release tag. Linux ARM wheels build on a
native ARM runner with the official manylinux containers.

`omq-rs` publishes to RubyGems from
`.github/workflows/release-rubygems.yml`. Prepare a release by bumping
`bindings/ruby/lib/omq/rs/version.rb` and
`bindings/ruby/ext/omq_rs_native/Cargo.toml`, updating
`bindings/ruby/CHANGELOG.md`, running `bundle lock --local` to refresh the
local gem version in `Gemfile.lock`, and running `cargo update -p omq_rs_native`
inside `bindings/ruby`. Publish the required `omq-proto` and `omq-tokio`
versions before pushing the Ruby tag. The release workflow installs the built
source gem outside the checkout with a fresh `GEM_HOME` on Ruby 3.3 and 4.1,
then checks loading, features, CURVE keys, and TCP/LZ4/Zstd messaging before
publication. Normal CI checks the packaged manifest without requiring
unreleased core crates. After the PR is merged, push a tag:

```sh
git tag -a ruby-v0.2.4 -m "omq-rs 0.2.4"
git -c push.followTags=false push origin ruby-v0.2.4
```

After publication, fetch that exact version into a temporary directory and
run the same check against the downloaded artifact:

```sh
# From bindings/ruby; substitute the released version.
gem_dir="$(mktemp -d)"
(cd "$gem_dir" && gem fetch omq-rs --version 0.2.4)
ruby scripts/check-gem.rb "$gem_dir/omq-rs-0.2.4.gem"
```

`OMQ.java` publishes to Maven Central from
`.github/workflows/release-java.yml`. Prepare a release by adding a
`bindings/java/CHANGELOG.md` entry. The workflow version comes from the tag
or manual `workflow_dispatch` input; `pom.xml` normally stays at
`${revision}`. Required repository secrets are `CENTRAL_USERNAME`,
`CENTRAL_PASSWORD`, `MAVEN_GPG_PRIVATE_KEY`, and `MAVEN_GPG_PASSPHRASE`.
After the PR is merged, push a tag:

```sh
git tag -a omq-java-v0.3.4 -m "OMQ.java 0.3.4"
git -c push.followTags=false push origin omq-java-v0.3.4
```

The workflow publishes with `central.autoPublish=true` and waits until Central
reports the deployment as published.

`OMQ.go` is a Go subdirectory module. It has no registry account or upload
step; the Git tag is the release. After the PR is merged, push a subdirectory
module tag from `main`:

```sh
git tag -a bindings/go/v0.1.2 -m "OMQ.go 0.1.2"
git -c push.followTags=false push origin bindings/go/v0.1.2
go list -m github.com/paddor/omq.rs/bindings/go@v0.1.2
```

The public Go module proxy discovers the version from that tag.

`OMQ.node` publishes to npm from `.github/workflows/release-node.yml`.
Prepare a release by bumping `bindings/node/Cargo.toml`, its local package in
`bindings/node/Cargo.lock`, the root `package.json` version, both root
`package-lock.json` package versions, every `bindings/node/npm/*/package.json`
version, and the changelog. Do not check root `optionalDependencies` into
`package.json` or `package-lock.json`.
`scripts/prepare-release.js` adds them after `npm ci` and after every platform
package has been built. Validate the prepared tree with:

```sh
(cd bindings/node && npm ci)
(cd bindings/node && npm run release:prepare -- VERSION --dry-run)
```

The workflow version comes from the tag or manual `workflow_dispatch` input.
It builds all platform native addons, packs platform packages, smoke-tests
host tarballs, publishes platform packages first, then publishes the root
package.

Publishing uses npm trusted publishing with GitHub Actions OIDC. No npm token
secret is required by the workflow. In npm, configure a trusted publisher for
each package before tagging:

```text
GitHub owner: paddor
GitHub repository: omq.rs
Workflow filename: release-node.yml
Environment name: npm
Allowed action: npm publish
```

Configure these packages:

```text
@paddor/omq-node
@paddor/omq-node-darwin-arm64
@paddor/omq-node-darwin-x64
@paddor/omq-node-linux-arm64-gnu
@paddor/omq-node-linux-arm64-musl
@paddor/omq-node-linux-x64-gnu
@paddor/omq-node-linux-x64-musl
@paddor/omq-node-win32-arm64-msvc
@paddor/omq-node-win32-x64-msvc
```

If the packages do not exist yet, npm trusted publishing cannot be configured
for them. Bootstrap the first publish with a user-approved manual publish or a
publish-capable npm token, then add the trusted publishers before the next CI
release. After the PR is merged and trusted publishers are configured, push a
tag:

```sh
git tag -a omq-node-v0.2.1 -m "OMQ.node 0.2.1"
git -c push.followTags=false push origin omq-node-v0.2.1
```

`OMQ.Net` publishes to NuGet from `.github/workflows/release-dotnet.yml`.
Prepare a release by bumping `bindings/dotnet/Omq.Net.csproj` and adding a
`bindings/dotnet/CHANGELOG.md` entry. After the PR is merged, push a tag:

```sh
git tag -a omq-dotnet-v0.2.0 -m "OMQ.Net 0.2.0"
git -c push.followTags=false push origin omq-dotnet-v0.2.0
```

`OMQ.lua` publishes to LuaRocks. Prepare a release by adding a versioned
rockspec and `bindings/lua/CHANGELOG.md` entry. After the PR is merged, tag the
same commit before uploading the rockspec. The upload leaves
`omq-0.2.2-1.src.rock` in the current directory; delete it.

```sh
git tag -a omq-lua-v0.2.2 -m "OMQ.lua 0.2.2"
git -c push.followTags=false push origin omq-lua-v0.2.2
luarocks upload bindings/lua/omq-0.2.2-1.rockspec
rm omq-0.2.2-1.src.rock
```

`OMQ.beam` publishes the `omq`, `omq_elixir`, and `omq_gleam` packages to Hex.
Prepare `omq` on the bindings PR by bumping `bindings/beam/native/Cargo.toml`
and `bindings/beam/src/omq.app.src` and adding a `bindings/beam/CHANGELOG.md`
entry. After it merges, publish `omq`, then bump the wrappers on a second PR
and publish them, following `bindings/beam/DEVELOPMENT.md`.

`OMQ.dart` publishes the `omq` package to pub.dev from
`.github/workflows/release-dart.yml`. Its build hook downloads the prebuilt
`libomq_zmq` of the omq-libzmq release pinned in
`bindings/dart/lib/src/hook/libomq_zmq.dart`, so release omq-libzmq and its
binaries first. Prepare a release by pinning that version, bumping
`bindings/dart/pubspec.yaml`, and adding a `bindings/dart/CHANGELOG.md`
entry:

```sh
ruby bindings/dart/scripts/pin_libomq_zmq.rb 0.11.2
```

pub.dev automates publishing only for packages that exist, so publish the
first version by hand from `bindings/dart` with `dart pub publish`. Then, on
the package's Admin page, enable publishing from GitHub Actions for
`paddor/omq.rs` with the tag pattern `omq-dart-v{{version}}`. After the PR is
merged, push a tag. Once pub.dev lists the version, check it from there:

```sh
git tag -a omq-dart-v0.1.0 -m "OMQ.dart 0.1.0"
git -c push.followTags=false push origin omq-dart-v0.1.0
ruby bindings/dart/scripts/test_prebuilt.rb --hosted 0.1.0
```

`OMQ.php` installs with PIE from the separate repository
`paddor/omq-binding.php`, which Packagist lists under the same name.
`bindings/php/scripts/export_pie.rb` copies `bindings/php/native` there,
replaces the omq-libzmq path dependency with its crates.io release, commits,
and tags. That repository's release workflow builds `zmq.so` for each PHP
version, thread-safety mode, and platform and attaches the PIE archives to
the GitHub release, so release omq-libzmq first. Prepare a release by bumping
`bindings/php/native/Cargo.toml` on a PR. After the PR is merged, export and
push from the merged `main` commit. A manual run of the workflow builds
every archive and runs the OMQ.php tests on it without publishing; the tag
publishes. `export_pie.rb` creates the tag locally, so push it only after
the manual run passes. If the run fails, fix it on omq.rs, delete the local
tag with `git -C /tmp/omq-binding.php tag -d 0.1.1`, and export again.
Once Packagist lists the version, check it in every image:

```sh
git clone git@github.com:paddor/omq-binding.php.git /tmp/omq-binding.php
ruby bindings/php/scripts/export_pie.rb 0.1.1 /tmp/omq-binding.php
git -C /tmp/omq-binding.php -c push.followTags=false push origin HEAD
gh workflow run release.yml --repo paddor/omq-binding.php --ref main
git -C /tmp/omq-binding.php push origin 0.1.1
GITHUB_TOKEN=$(gh auth token) ruby scripts/test-php-matrix.rb --all --rmi --pie 0.1.1
```

Packagist picks up the tag through its GitHub hook. One-time setup: create
the `paddor/omq-binding.php` repository, submit it on Packagist, and enable
Packagist's GitHub integration for it.

`OMQ.zig` is released from the repository tag. Prepare a release by updating
`bindings/zig/build.zig.zon` and `bindings/zig/CHANGELOG.md`. After the PR is
merged, push a tag:

```sh
git tag -a omq-zig-v0.1.0 -m "OMQ.zig 0.1.0"
git -c push.followTags=false push origin omq-zig-v0.1.0
```

## Crates To Check

`yring`, `fanring`, `omq-proto`, `omq-shm`, `omq-tokio`, `omq-libzmq`, `pyomq`.
