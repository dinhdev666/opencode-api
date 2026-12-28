## What changed

<!-- One paragraph: the behaviour change and why it is needed. -->

## How it was verified

<!-- The commands you ran, plus anything checked by hand. -->

## Checklist

- [ ] `cargo fmt --all -- --check` passes.
- [ ] `cargo clippy --all-targets -- -D warnings` is clean.
- [ ] `cargo test` passes on a fresh clone (the release smoke test is ignored by default).
- [ ] `cargo build --release` succeeds.
- [ ] `cargo test --test smoke_release -- --ignored` passes.
- [ ] `cargo audit` reports no advisory in the locked dependencies.
- [ ] Commits pass `cargo run --quiet --bin lint-commits -- --head HEAD` (Conventional Commits).
- [ ] New behaviour is covered by a test; a bug fix has a regression test.
- [ ] `docs/ARCHITECTURE.md` and the relevant reference doc are updated when a
      contract, an environment variable or a wire format changed.
- [ ] No secrets, no debug logging, no commented-out code.
- [ ] Rust switchover/release PR only: update `main` branch protection required
      checks to `Commit messages` + `Verify (Rust ubuntu-latest)` +
      `Verify (Rust windows-latest)` (replacing the removed `Verify (Node …)`
      names).
