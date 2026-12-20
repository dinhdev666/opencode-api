/**
 * Process-local drain state.
 *
 * Draining takes one instance out of a load-balancer rotation before shutdown:
 * `/ready` turns unavailable and new model-executing requests are rejected
 * before their bodies are parsed, while in-flight buffered and streamed turns
 * continue. It never stops the event hub or the upstream process.
 */
export interface DrainState {
  draining: boolean;
  since: number | null;
}

export class DrainController {
  #since: number | null = null;

  get draining(): boolean {
    return this.#since !== null;
  }

  get since(): number | null {
    return this.#since;
  }

  state(): DrainState {
    return { draining: this.draining, since: this.#since };
  }

  /** Enter draining mode. Idempotent: a second call keeps the original timestamp. */
  start(now = Date.now()): DrainState {
    this.#since ??= now;
    return this.state();
  }

  /** Leave draining mode. Idempotent. */
  resume(): DrainState {
    this.#since = null;
    return this.state();
  }
}
