/**
 * Hard performance budgets, run by the additive `Performance benchmarks` CI job
 * and by `pnpm bench:perf`.
 *
 * The unit gate used to assert strict wall-clock ceilings while running on
 * shared Linux and Windows runners, so a loaded runner could fail without a
 * code regression. Correctness stays in `test/`; the timing floors live here so
 * they are measured once, on a dedicated Ubuntu job, and can be tuned without
 * weakening a required assertion.
 */
import { performance } from "node:perf_hooks";
import { normaliseEffort } from "../src/adapter/common/reasoning.ts";
import { StopSequenceFilter } from "../src/adapter/common/stop.ts";
import { parseToolCallBody } from "../src/adapter/common/tools.ts";

/** Run `fn` and report whether it stayed inside `budgetMs`. */
function measure(name, budgetMs, fn) {
  const started = performance.now();
  const result = fn();
  const elapsed = performance.now() - started;
  const passed = elapsed < budgetMs && result === true;
  console.log(`${passed ? "PASS" : "FAIL"}  ${name}: ${elapsed.toFixed(1)} ms (budget ${budgetMs} ms)`);
  return passed;
}

const results = [];

// A tail that shares a prefix with the declared stop sequence must cost one
// bounded KMP step per delta, not a suffix walk over every possible length.
results.push(
  measure("stop-sequence 20 000 deltas under a 256-character near-match", 1_000, () => {
    const sequence = "a".repeat(256);
    const delta = `${"a".repeat(255)}b`;
    const deltas = 20_000;
    const filter = new StopSequenceFilter([sequence]);
    let visible = "";
    for (let index = 0; index < deltas; index += 1) visible += filter.push(delta);
    visible += filter.finish();
    return visible.length === delta.length * deltas;
  }),
);

// The alias lookup runs for every catalogue variant and several times per
// completion; 20 000 full passes over the 19-entry table must stay cheap.
results.push(
  measure("normaliseEffort 20 000 passes over 19 spellings", 500, () => {
    const spellings = [
      "none",
      "off",
      "disabled",
      "false",
      "minimal",
      "min",
      "lowest",
      "low",
      "medium",
      "mid",
      "default",
      "normal",
      "high",
      "xhigh",
      "extrahigh",
      "veryhigh",
      "max",
      "maximum",
      "highest",
    ];
    for (let round = 0; round < 20_000; round += 1) {
      for (const spelling of spellings) normaliseEffort(spelling);
    }
    return true;
  }),
);

// A whitespace-only body used to retry the leading `\s*` at every offset.
results.push(
  measure("parseToolCallBody 64 KiB whitespace body", 250, () => {
    const body = " ".repeat(64 * 1024);
    return parseToolCallBody(body).length === 0;
  }),
);

results.push(
  measure("parseToolCallBody trailing comma after 64 KiB whitespace", 250, () => {
    const whitespace = " ".repeat(64 * 1024);
    return parseToolCallBody(`{"name":"a","arguments":{"x":1},${whitespace}}`).length === 1;
  }),
);

if (results.some((passed) => !passed)) {
  console.error("\nA performance budget regressed.");
  process.exit(1);
}
console.log(`\nAll ${results.length} performance budgets passed.`);
