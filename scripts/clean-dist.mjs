#!/usr/bin/env node
/**
 * Remove the emitted `dist/` tree.
 *
 * `pnpm build` runs this first. `tsc` overwrites the files it still emits but
 * never deletes the output of a source file that was removed or renamed, so a
 * stale module could survive into `pnpm start`, `pnpm smoke:dist` and the
 * Docker image. Uses `node:fs` so cleaning needs no extra dependency.
 *
 * Exits 0 whether or not `dist/` existed.
 */
import { rmSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const projectRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

rmSync(path.join(projectRoot, "dist"), { recursive: true, force: true });
console.log("clean: removed dist/");
