## What changes

Before:

After:

## How it was tested

- [ ] `cargo test` on quinn, quiche and both
- [ ] `cargo clippy --all-targets --features quinn,quiche -- -D warnings`
- [ ] `cd web && node --test` (if `web/` or the wire format changed)
- [ ] CHANGELOG.md updated (if users would notice)
