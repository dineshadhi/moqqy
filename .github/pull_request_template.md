## What changes

Before:

After:

## How it was tested

- [ ] `cargo test` on quinn, quiche and both
- [ ] `cargo clippy --workspace --all-targets --features quinn,quiche,tokio -- -D warnings`
- [ ] `cd web && node --test` (if `web/` or the wire format changed)
- [ ] `cd site && node --test` (if `site/` changed)
- [ ] CHANGELOG.md updated (if users would notice)
