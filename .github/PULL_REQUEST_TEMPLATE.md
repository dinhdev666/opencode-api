## What changed

<!-- One paragraph: the behaviour change and why it is needed. -->

## How it was verified

<!-- The commands you ran, plus anything checked by hand. -->

## Checklist

- [ ] `cargo fmt --all -- --check` passes.
- [ ] `cargo clippy --all-targets -- -D warnings` is clean.
- [ ] `cargo build --release` succeeds.
- [ ] `cargo test` passes (it includes the release smoke test, so build the release binary first).
- [ ] `cargo test --test smoke_release` passes.
- [ ] `cargo audit` reports no advisory in the locked dependencies.
- [ ] Commits pass `cargo run --quiet --bin lint-commits -- --head HEAD` (Conventional Commits).
- [ ] New behaviour is covered by a test; a bug fix has a regression test.
- [ ] `docs/ARCHITECTURE.md` and the relevant reference doc are updated when a
      contract, an environment variable or a wire format changed.
- [ ] No secrets, no debug logging, no commented-out code.
