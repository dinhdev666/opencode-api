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
    record.cancelledByOperator = true;
    if (!record.controller.signal.aborted) {
      record.controller.abort(
        new ApiError(503, "upstream_error", "The request was cancelled by an operator.", {
          code: "request_cancelled",
        }),
      );
    }
    return true;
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

  list(): ActiveTurnInfo[] {
    return [...this.#turns.values()]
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
      }))
      .sort((left, right) => left.startedAtMs - right.startedAtMs);
  }
}
