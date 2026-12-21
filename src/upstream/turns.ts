/**
 * In-flight completion inventory and targeted operator cancellation.
 *
 * A turn gets a server-generated id (never the caller's request id, which can
 * collide). Cancelling one aborts only that turn's signal; other turns sharing
 * the same upstream process are untouched.
 */
import { randomUUID } from "node:crypto";
import { ApiError } from "../errors.js";

export type TurnPhase = "preparing" | "running";

export interface ActiveTurnInfo {
  turnId: string;
  requestId: string | null;
  surface: string;
  model: string;
  stream: boolean;
  sessionId: string | null;
  phase: TurnPhase;
  startedAt: string;
  startedAtMs: number;
  /** True once an operator cancelled this turn through the registry. */
  cancelledByOperator: boolean;
}

interface TurnRecord extends ActiveTurnInfo {
  readonly controller: AbortController;
  cancelledByOperator: boolean;
}

export interface RegisterTurnInput {
  requestId?: string;
  surface: string;
  model: string;
  stream: boolean;
}

export interface TurnPatch {
  model?: string;
  sessionId?: string;
  phase?: TurnPhase;
}

export interface TurnListFilter {
  /** Exact request id to match; omitted returns every active turn. */
  requestId?: string;
}

export class TurnRegistry {
  readonly #turns = new Map<string, TurnRecord>();

  register(input: RegisterTurnInput): { turnId: string; signal: AbortSignal } {
    const startedAtMs = Date.now();
    const turnId = `turn_${randomUUID().replace(/-/g, "")}`;
    const controller = new AbortController();
    this.#turns.set(turnId, {
      turnId,
      requestId: input.requestId ?? null,
      surface: input.surface,
      model: input.model,
      stream: input.stream,
      sessionId: null,
      phase: "preparing",
      startedAt: new Date(startedAtMs).toISOString(),
      startedAtMs,
      controller,
      cancelledByOperator: false,
    });
    return { turnId, signal: controller.signal };
  }

  update(turnId: string, patch: TurnPatch): void {
    const record = this.#turns.get(turnId);
    if (record === undefined) return;
    if (patch.model !== undefined) record.model = patch.model;
    if (patch.sessionId !== undefined) record.sessionId = patch.sessionId;
    if (patch.phase !== undefined) record.phase = patch.phase;
  }

  /** Abort exactly one active turn. Unknown ids are an idempotent no-op. */
  cancel(turnId: string): boolean {
    const record = this.#turns.get(turnId);
    if (record === undefined) return false;
    this.#cancelRecord(record);
    return true;
  }

  /** Abort every active turn carrying `requestId`. Returns the number matched. */
  cancelByRequestId(requestId: string): number {
    let matched = 0;
    for (const record of this.#turns.values()) {
      if (record.requestId !== requestId) continue;
      this.#cancelRecord(record);
      matched += 1;
    }
    return matched;
  }

  /** Abort every active turn (operator maintenance). Returns the number matched. */
  cancelAll(): number {
    let matched = 0;
    for (const record of this.#turns.values()) {
      this.#cancelRecord(record);
      matched += 1;
    }
    return matched;
  }

  #cancelRecord(record: TurnRecord): void {
    record.cancelledByOperator = true;
    if (!record.controller.signal.aborted) {
      record.controller.abort(
        new ApiError(503, "upstream_error", "The request was cancelled by an operator.", {
          code: "request_cancelled",
        }),
      );
    }
  }

  wasCancelledByOperator(turnId: string): boolean {
    return this.#turns.get(turnId)?.cancelledByOperator === true;
  }

  remove(turnId: string): void {
    this.#turns.delete(turnId);
  }

  size(): number {
    return this.#turns.size;
  }

  list(filter: TurnListFilter = {}): ActiveTurnInfo[] {
    return [...this.#turns.values()]
      .filter((record) => filter.requestId === undefined || record.requestId === filter.requestId)
      .map((record) => ({
        turnId: record.turnId,
        requestId: record.requestId,
        surface: record.surface,
        model: record.model,
        stream: record.stream,
        sessionId: record.sessionId,
        phase: record.phase,
        startedAt: record.startedAt,
        startedAtMs: record.startedAtMs,
        cancelledByOperator: record.cancelledByOperator,
      }))
      .sort((left, right) => left.startedAtMs - right.startedAtMs);
  }

  /** First active turn registered with `requestId`, if any. */
  findByRequestId(requestId: string): ActiveTurnInfo | undefined {
    return this.list({ requestId })[0];
  }
}
