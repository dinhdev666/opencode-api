## What changed

<!-- One paragraph: the behaviour change and why it is needed. -->

## How it was verified

<!-- The commands you ran, plus anything checked by hand. -->

## Checklist

- [ ] `pnpm typecheck` passes.
- [ ] `pnpm build` passes.
- [ ] `pnpm test` passes.
- [ ] `pnpm smoke:dist` passes (it needs `pnpm build` first).
- [ ] `pnpm audit --prod` reports no advisory in the shipped dependencies.
- [ ] Commits pass `pnpm lint:commits` (Conventional Commits).
- [ ] New behaviour is covered by a test; a bug fix has a regression test.
- [ ] `docs/ARCHITECTURE.md` and the relevant reference doc are updated when a
      contract, an environment variable or a wire format changed.
- [ ] No secrets, no debug logging, no commented-out code.
