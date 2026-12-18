# Contributing to moqqy

Thanks for helping. Bug reports, interop results against other relays and
pull requests are all welcome.

## Before you start

For anything larger than a small fix, open an issue first so the approach can
be agreed before you write the code. MoQ Transport is still an IETF draft;
moqqy tracks one draft version at a time (currently draft-18), so changes
should cite the section of the draft they implement.

## Where things are

| Folder | What it is | Checked with |
| --- | --- | --- |
| `crates/moqqy-proto` | Sans-I/O core and both QUIC backends | `cargo test -p moqqy-proto` |
| `crates/moqqy-service` | Publisher, subscriber and relay | `cargo test -p moqqy-service` |
| `crates/moqqy-cli` | File and FFmpeg pipe client | [End-to-end tests](crates/moqqy-cli/README.md#end-to-end-tests) |
| `crates/moqqy-rs` | Socket drivers, examples and integration tests | `cargo test -p moqqy-rs --features tokio` |
| `crates/moqqy-relay` | The relay program | CI's Relay step, which runs both client examples through it |
| `interop/` | The interop runner's test client (`interop/test-client`), Docker images and report script | The Interop workflow |
| `web/` | The browser library: plain JavaScript, no build step | `cd web && node --test` |
| `site/` | moqqy.com: pages, Worker, browser tests | `cd site && node --test` |
| `docs/` | Design notes | |

The Rust crates are one Cargo workspace, so run `cargo` from the repository
root. The site serves the browser library at `/js/moqqy/`: `node serve.js`
serves it straight from `web/src`, and wrangler copies it into
`site/public/js/moqqy/` before a deploy, so change it in `web/src` only.

## Building

You need Rust 1.88 or newer. The `quiche` backend also needs `cmake` and
`clang` to build BoringSSL.

```sh
cargo build                                  # quinn only (the default)
cargo build --no-default-features --features quiche
cargo build --features quinn,quiche          # both backends
```

## Checks

CI runs these on every pull request, so running them first saves a round
trip:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --features quinn,quiche,tokio -- -D warnings
cargo test --no-default-features --features quinn
cargo test --no-default-features --features quiche
cargo test --features quinn,quiche
(cd web && node --test)
(cd site && node --test)
```

The live relay tests (`crates/moqqy-rs/tests/relay.rs`, `site/e2e/browser.mjs`) run only when
`MOQQY_RELAY_PUB_SUB_TOKEN` and `MOQQY_RELAY_SUB_TOKEN` are set; see the
README. Never paste a relay token into an issue, a log or a commit.

## Guidelines

- Keep the core sans-io: no sockets, threads, clocks or async runtimes outside
  the `io` module. Time comes in as an argument.
- Keep behaviour the same on both backends, and test it on both.
- Wire format changes need a unit test with bytes taken from the draft or
  checked against another implementation. If the JavaScript client is
  affected, regenerate `web/test/vectors.json` with
  `MOQQY_UPDATE_VECTORS=1 cargo test -p moqqy-rs --test web_vectors` and update
  `web/src`.
- Add a line to `CHANGELOG.md` under Unreleased for anything a user would
  notice.
- Write pull request descriptions that say what changed for a user and how it
  was tested.

## Licence

By contributing you agree that your work is dual-licensed under MIT OR
Apache-2.0, like the rest of the project, without any additional terms.

## Releasing (maintainers)

Each library has its own version in its crate manifest and its own GitHub
Actions workflow. All three use the repository secret `CARGO_REGISTRY_TOKEN`.
Manual runs default to a dry run. Clearing that option publishes only the
selected package. Every successful publish creates a GitHub release for
the published commit. Manual publishes create the matching tag if needed.
Dry runs skip both uploads and releases.

| Workflow | Tag | Manifest |
|---|---|---|
| Publish moqqy-proto | `moqqy-proto-vX.Y.Z` | `crates/moqqy-proto/Cargo.toml` |
| Publish moqqy-service | `moqqy-service-vX.Y.Z` | `crates/moqqy-service/Cargo.toml` |
| Publish moqqy-rs | `moqqy-rs-vX.Y.Z` | `crates/moqqy-rs/Cargo.toml` |

1. Update the package version and `Cargo.lock`. Update the matching
   dependency under `[workspace.dependencies]` in the root manifest
   when a consumer needs the newer API.
2. Add release notes under `## [X.Y.Z] - YYYY-MM-DD` in `CHANGELOG.md`.
   The workflow uses this section when present and asks GitHub to generate
   notes otherwise. Merge into `main` and push the matching crate tag or
   run the package workflow manually.
3. For a coordinated release, publish `moqqy-proto`, then `moqqy-service`,
   then `moqqy-rs`. Wait for each dependency to appear on crates.io before
   pushing the next tag.

Pull request CI verifies all three packages together, including changes that
depend on a protocol version awaiting publication.

If the GitHub release fails after crates.io accepts the upload, use
**Re-run failed jobs** in Actions to retry just the release job.
