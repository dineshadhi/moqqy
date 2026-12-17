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
| `crates/moqqy` | The library on crates.io: `src/`, `tests/`, `examples/` | `cargo test` |
| `crates/moqqy-relay` | The relay program | CI's Relay step, which runs both client examples through it |
| `interop/` | The interop runner's test client (`interop/test-client`), Docker images and report script | The Interop workflow |
| `web/` | The browser library: plain JavaScript, no build step | `cd web && node --test` |
| `site/` | moqqy.com: pages, Worker, Meet, browser tests | `cd site && node --test` |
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

The live relay tests (`crates/moqqy/tests/relay.rs`, `site/e2e/browser.mjs`) run only when
`MOQQY_RELAY_PUB_SUB_TOKEN` and `MOQQY_RELAY_SUB_TOKEN` are set; see the
README. Never paste a relay token into an issue, a log or a commit.

## Guidelines

- Keep the core sans-io: no sockets, threads, clocks or async runtimes outside
  the `io` module. Time comes in as an argument.
- Keep behaviour the same on both backends, and test it on both.
- Wire format changes need a unit test with bytes taken from the draft or
  checked against another implementation. If the JavaScript client is
  affected, regenerate `web/test/vectors.json` with
  `MOQQY_UPDATE_VECTORS=1 cargo test -p moqqy --test web_vectors` and update
  `web/src`.
- Add a line to `CHANGELOG.md` under Unreleased for anything a user would
  notice.
- Write pull request descriptions that say what changed for a user and how it
  was tested.

## Licence

By contributing you agree that your work is dual-licensed under MIT OR
Apache-2.0, like the rest of the project, without any additional terms.

## Releasing (maintainers)

1. Move the Unreleased entries in `CHANGELOG.md` under a new
   `## [x.y.z] - YYYY-MM-DD` heading and bump `version` under
   `[workspace.package]` in the root `Cargo.toml`.
2. Merge that to `main`, then tag it: `git tag vx.y.z && git push origin vx.y.z`.
3. The Release workflow checks the tag against `Cargo.toml`, runs the tests,
   publishes to crates.io with the `CARGO_REGISTRY_TOKEN` secret and creates a
   GitHub release from the changelog section.

Run the Release workflow by hand with "dry run" ticked to check a release
without publishing.
