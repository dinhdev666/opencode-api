/**
 * Completion orchestrator.
 *
 * Owns the entire lifecycle of one caller request: model resolution, thinking
 * effort mapping, sticky-session selection, prompt composition, streaming of
 * upstream events, cancellation and bookkeeping.
 *
 * Public API surfaces consume `runCompletion` and only translate the resulting
 * event stream into their own wire format.
 */
import { DEFAULT_VARIANT, resolveVariant, type VariantDecision } from "../adapter/common/reasoning.js";
import { createToolBridge, renderTranscript, type ToolBridge } from "../adapter/common/tools.js";
import { EMPTY_USAGE, addUsage, estimateConversationTokens, estimateTokens, toUsage } from "../adapter/common/usage.js";
import type { Config } from "../config.js";
import { ApiError, fromUpstreamError, toApiError } from "../errors.js";
import { buildDataUri } from "../media/resolve.js";
import type { Logger } from "../logger.js";
import type { Metrics } from "../metrics/registry.js";
import type { UsageLedger } from "../usage/ledger.js";
import type {
  Attachment,
  CompletionEvent,
  FinishReason,
  InternalMessage,
  InternalRequest,
  NativeToolActivity,
  ResponseFormat,
  ToolCall,
  Usage,
} from "../types/internal.js";
import type {
  OpencodeAssistantMessage,
  OpencodeEvent,
  OpencodeFinish,
  OpencodeModelInfo,
  OpencodeMessage,
  OpencodePromptFileAttachment,
  OpencodeStructuredError,
} from "../types/opencode.js";
import { numberOrZero } from "../util.js";
import type { OpencodeClient } from "./client.js";
import type { EventHub } from "./events.js";
import type { ModelRegistry, ResolvedModel } from "./models.js";
import { hashTools, type SessionStore } from "./sessions.js";
import type { TurnRegistry } from "./turns.js";

export interface CompletionDeps {
  client: OpencodeClient;
  events: EventHub;
  models: ModelRegistry;
  sessions: SessionStore;
  config: Config;
  log: Logger;
  metrics: Metrics;
  /** Optional operational ledger; production wiring always supplies one. */
  usage?: UsageLedger;
  /** Optional active-turn registry for inventory and targeted cancellation. */
  turns?: TurnRegistry;
}

export interface CompletionOptions {
  signal?: AbortSignal;
  /** Correlates the one per-turn audit log line with the HTTP request. */
  requestId?: string;
  /** Non-reversible caller identity for the usage ledger. */
  keyFingerprint?: string;
}

interface Prepared {
  request: InternalRequest;
  resolved: { canonical: string; providerID: string; modelID: string };
  modelInfo?: OpencodeModelInfo;
  decision: VariantDecision;
  bridge: ToolBridge;
  agent: string;
  sessionId: string;
  reused: boolean;
  promptText: string;
  promptFiles: OpencodePromptFileAttachment[];
  key: string;
  /** Permission profile the upstream session was created under. */
  permissionProfile: string;
  /**
   * Fingerprint of the request's tool definitions.
   *
   * Computed once in `prepare()` for `sessions.acquire()` and carried here so
   * `finalise()` does not sort and serialise the whole tool array a second time
   * on the SSE-delivery path.
   */
  toolsHash: string;
  /** Previous turn ended before the upstream turn terminal; guard next reuse. */
  possibleLeftovers: boolean;
  /** Assistant message ids seen in that previous turn. */
  previousMessageIds: readonly string[];
}

/** Aggregated result of a non-streaming completion. */
export interface CollectedCompletion {
  text: string;
  reasoning: string;
  calls: ToolCall[];
  finishReason: FinishReason;
  usage: Usage;
  sessionId: string;
  messageId: string;
  model: string;
  agent: string;
  variant?: string;
  reasoningEnabled: boolean;
  reusedSession: boolean;
  nativeTools: NativeToolActivity[];
  note?: string;
  /** Provider-reported cost of the turn, when the upstream reported one. */
  cost?: number;
  /** Visible-item arrival order for adapters whose output is order-sensitive. */
  outputOrder?: Array<"text" | "reasoning">;
  /** Requested model that failed over to the model that actually answered. */
  fallbackFrom?: string;
  fallbackAttempts?: number;
}

/**
 * Run one completion, emitting normalised events.
 *
 * Errors raised while preparing (unknown model, unsupported modality, session
 * creation) are thrown before any output; failures after the upstream turn has
 * started are emitted as an `error` event so streaming callers can report them
 * mid-stream. Every pre-flight failure is counted in `completions_total` with
 * the model label that is actually known: `"unknown"` when resolution itself
 * failed, the resolved `provider/model` otherwise.
 */
async function* runCompletionCore(
  request: InternalRequest,
  deps: CompletionDeps,
  options: CompletionOptions = {},
): AsyncGenerator<CompletionEvent> {
  const agent = request.agent ?? deps.config.agent;
  let resolved: ResolvedModel | undefined;
  let prepared: Prepared | undefined;

  try {
    // Model resolution and the rest of the pre-flight work sit inside the same
    // `try` so a failure in either is counted exactly once; `prepared` staying
    // `undefined` is what distinguishes a pre-flight failure below.
    resolved = await deps.models.resolve(request.model);
    // The caller's signal reaches `createSession()` exactly like the replay
    // below: without it a disconnect while `POST /api/session` is in flight
    // parked the handler for the full request budget, then created (and
    // immediately deleted) a session for a caller that was already gone.
    prepared = await prepare(resolved, request, deps, agent, {
      forceFresh: false,
      ...(options.signal ? { signal: options.signal } : {}),
    });

    try {
      yield* execute(prepared, deps, options);
    } catch (error) {
      const apiError = toApiError(error, "OpenCode completion failed.");
      if (prepared.reused && isStaleSession(apiError)) {
        deps.log.info({ sessionId: prepared.sessionId }, "sticky session vanished upstream; replaying on a new session");
        deps.sessions.invalidate(prepared.key, "stale-session", prepared.sessionId);
        // The replay is itself fallible. `execute()` releases its own record in
        // `finally`, so never let a replay failure escape the generator: surface
        // it as an `error` event and make sure the fresh slot is not left busy.
        let fresh: Prepared | undefined;
        try {
          fresh = await prepare(resolved, request, deps, agent, { forceFresh: true, ...(options.signal ? { signal: options.signal } : {}) });
          yield* execute(fresh, deps, options);
        } catch (replayError) {
          const replayApiError = toApiError(replayError, "OpenCode completion replay failed.");
          if (fresh) deps.sessions.release(fresh.key, fresh.sessionId, false);
          recordCompletionFailure(deps, request, resolved.canonical, replayApiError);
          yield { kind: "error", error: replayApiError };
        }
        return;
      }
      deps.sessions.release(prepared.key, prepared.sessionId, false);
      recordCompletionFailure(deps, request, prepared.resolved.canonical, apiError);
      yield { kind: "error", error: apiError };
    }
  } catch (error) {
    // Pre-flight failure: model resolution, modality validation or session
    // creation. Before this, `prepare()` ran outside any handler, so those exits
    // never reached `completions_total` at all (`docs/API.md` and
    // `docs/ARCHITECTURE.md` §4.3 promise an outcome for every exit). The thrown
    // error is passed through unchanged.
    if (prepared !== undefined) throw error;
    recordPreflightFailure(deps, request, resolved?.canonical ?? "unknown", error);
    throw error;
  }
}

/**
 * Run one completion through the operational wrapper:
 * active-turn tracking, targeted cancellation, optional pre-output model
 * fallback, first-token metrics, the process usage ledger and one audit line.
 */
export async function* runCompletion(
  request: InternalRequest,
  deps: CompletionDeps,
  options: CompletionOptions = {},
): AsyncGenerator<CompletionEvent> {
  const startedAt = process.hrtime.bigint();
  const stream = String(request.stream);
  const labels = { surface: request.surface, stream };
  deps.metrics.activeCompletions.inc(labels);

  const turn = deps.turns?.register({
    ...(options.requestId === undefined ? {} : { requestId: options.requestId }),
    surface: request.surface,
    model: request.model,
    stream: request.stream,
  });
  const turnId = turn?.turnId;
  const signal =
    turn === undefined
      ? options.signal
      : options.signal === undefined
        ? turn.signal
        : AbortSignal.any([options.signal, turn.signal]);
  const coreOptions: CompletionOptions = {
    ...options,
    ...(signal === undefined ? {} : { signal }),
  };

  let model = request.model;
  let sessionId = "";
  let reusedSession = false;
  let latestUsage: Usage = { ...EMPTY_USAGE };
  let latestCost: number | undefined;
  let finishReason: FinishReason | undefined;
  let firstTokenSeconds: number | undefined;
  let attempts = 0;
  let usedFallback = false;
  let settled = false;

  const elapsedMs = (): number => Number(process.hrtime.bigint() - startedAt) / 1_000_000;

  const settle = (outcome: "success" | "failed" | "cancelled", reason: FinishReason, error?: ApiError): void => {
    if (settled) return;
    settled = true;
    const milliseconds = elapsedMs();
    deps.usage?.record({
      outcome,
      keyFingerprint: options.keyFingerprint ?? "anonymous",
      surface: request.surface,
      model,
      usage: latestUsage,
      ...(latestCost === undefined ? {} : { cost: latestCost }),
    });
    deps.log.info(
      {
        requestId: options.requestId ?? null,
        surface: request.surface,
        model,
        stream: request.stream,
        outcome,
        finishReason: reason,
        errorCode: error === undefined ? "" : metricErrorCode(error.code, deps.log),
        sessionId: sessionId === "" ? null : sessionId,
        reusedSession,
        attempts,
        ...(usedFallback ? { fallbackFrom: request.model } : {}),
        durationMs: Math.round(milliseconds),
        ...(firstTokenSeconds === undefined ? {} : { firstTokenMs: Math.round(firstTokenSeconds * 1000) }),
        inputTokens: latestUsage.inputTokens,
        outputTokens: latestUsage.outputTokens,
        reasoningTokens: latestUsage.reasoningTokens,
        cacheReadTokens: latestUsage.cacheReadTokens,
        cacheWriteTokens: latestUsage.cacheWriteTokens,
        ...(latestCost === undefined ? {} : { cost: latestCost }),
      },
      "completion finished",
    );
  };

  const outcomeForFinish = (reason: FinishReason): "success" | "failed" | "cancelled" =>
    reason === "error" ? "failed" : reason === "cancelled" ? "cancelled" : "success";
  const outcomeForError = (error: ApiError): "failed" | "cancelled" =>
    (turnId !== undefined && deps.turns?.wasCancelledByOperator(turnId) === true) ||
    error.code === "request_cancelled" ||
    error.status === 499
      ? "cancelled"
      : "failed";
  const operatorCancellation = (): ApiError =>
    new ApiError(503, "upstream_error", "The request was cancelled by an operator.", {
      code: "request_cancelled",
    });

  const configured = deps.config.modelFallbacks;
  const fallbacks =
    configured !== undefined && Object.hasOwn(configured, request.model) ? (configured[request.model] ?? []) : [];
  const candidates: string[] = [request.model];
  for (const fallback of fallbacks) {
    if (!candidates.includes(fallback)) candidates.push(fallback);
  }
  const orderedCandidates = orderCandidatesByHealth(deps.models, candidates);

  let observedFirstToken = false;
  try {
    for (let index = 0; index < orderedCandidates.length; index += 1) {
      const candidate = orderedCandidates[index] as string;
      if (candidate !== request.model) usedFallback = true;
      const attemptRequest: InternalRequest =
        candidate === request.model ? request : { ...request, model: candidate };
      attempts = index + 1;
      let attemptEmitted = false;
      let retry = false;

      try {
        for await (const event of runCompletionCore(attemptRequest, deps, coreOptions)) {
          if (event.kind === "error") rememberModelFailure(deps.models, candidate, event.error);
          if (!attemptEmitted && event.kind === "error") {
            if (
              isFallbackEligible(event.error) &&
              index < orderedCandidates.length - 1 &&
              deps.turns?.wasCancelledByOperator(turnId ?? "") !== true
            ) {
              retry = true;
              break;
            }
          }

          let outgoing: CompletionEvent = event;
          if (!attemptEmitted) {
            attemptEmitted = true;
            if (event.kind === "start" && candidate !== request.model) {
              outgoing = { ...event, fallbackFrom: request.model, fallbackAttempts: attempts };
            }
          }

          if (outgoing.kind === "start") {
            model = outgoing.model;
            sessionId = outgoing.sessionId;
            reusedSession = outgoing.reusedSession;
            if (turnId !== undefined) deps.turns?.update(turnId, { model, sessionId, phase: "running" });
          } else if (outgoing.kind === "usage") {
            latestUsage = outgoing.usage;
          } else if (outgoing.kind === "end") {
            if (outgoing.finishReason !== "error" && outgoing.finishReason !== "cancelled") {
              rememberModelSuccess(deps.models, candidate);
            }
            latestUsage = outgoing.usage;
            if (outgoing.cost !== undefined) latestCost = outgoing.cost;
            finishReason = outgoing.finishReason;
          } else if (outgoing.kind === "error") {
            finishReason = "error";
            latestUsage = outgoing.usage ?? latestUsage;
            if (outgoing.cost !== undefined) latestCost = outgoing.cost;
          }

          if (!observedFirstToken && isVisibleContentEvent(outgoing)) {
            observedFirstToken = true;
            firstTokenSeconds = Number(process.hrtime.bigint() - startedAt) / 1e9;
            deps.metrics.timeToFirstToken.observe(
              { surface: request.surface, model, stream },
              firstTokenSeconds,
            );
          }

          if (outgoing.kind === "error" && turnId !== undefined && deps.turns?.wasCancelledByOperator(turnId) === true) {
            const cancelled = operatorCancellation();
            finishReason = "error";
            settle("cancelled", "cancelled", cancelled);
            yield { kind: "error", error: cancelled };
            return;
          }
          if (outgoing.kind === "end") {
            settle(outcomeForFinish(outgoing.finishReason), outgoing.finishReason);
          } else if (outgoing.kind === "error") {
            settle(outcomeForError(outgoing.error), "error", outgoing.error);
          }
          yield outgoing;
        }
      } catch (error) {
        const apiError = toApiError(error, "OpenCode completion failed.");
        rememberModelFailure(deps.models, candidate, apiError);
        if (!attemptEmitted && isFallbackEligible(apiError) && index < orderedCandidates.length - 1) {
          retry = true;
        } else {
          settle(outcomeForError(apiError), "error", apiError);
          throw error;
        }
      }

      if (retry) continue;
      break;
    }
  } finally {
    settle("cancelled", finishReason ?? "cancelled");
    deps.metrics.activeCompletions.dec(labels);
    if (turnId !== undefined) deps.turns?.remove(turnId);
  }
}

function isVisibleContentEvent(event: CompletionEvent): boolean {
  switch (event.kind) {
    case "text_delta":
    case "reasoning_delta":
      return event.text.length > 0;
    case "text_end":
    case "reasoning_end":
      return event.text.length > 0;
    case "tool_calls":
      return event.calls.length > 0;
    default:
      return false;
  }
}

function isFallbackEligible(error: ApiError): boolean {
  if (error.code === "request_cancelled" || error.code === "upstream_unauthorized") return false;
  if (error.status === 429 || error.status === 502 || error.status === 503) return true;
  return (
    error.code === "provider.free-limit" ||
    error.code === "provider.rate-limit" ||
    error.code === "provider.unavailable" ||
    error.code === "overloaded_error" ||
    error.code === "upstream_unavailable" ||
    error.code === "upstream_unreachable"
  );
}

function rememberModelFailure(models: ModelRegistry, model: string, error: ApiError): void {
  if (typeof models.recordModelFailure === "function") models.recordModelFailure(model, error);
}

function rememberModelSuccess(models: ModelRegistry, model: string): void {
  if (typeof models.recordModelSuccess === "function") models.recordModelSuccess(model);
}

/**
 * Put healthy candidates first while keeping every configured candidate.
 *
 * When nothing is healthy the configured order is preserved, so the caller's
 * primary model is still attempted instead of failing locally on an open
 * circuit. A healthy fallback is tried before an unhealthy primary; an
 * unhealthy fallback is skipped while any healthy candidate remains. The
 * primary is appended as a last resort when only fallbacks were healthy.
 */
function orderCandidatesByHealth(models: ModelRegistry, candidates: readonly string[]): string[] {
  if (typeof models.isModelHealthy !== "function") return [...candidates];
  const primary = candidates[0];
  if (primary === undefined) return [];
  const healthy = candidates.filter((candidate) => models.isModelHealthy(candidate));
  if (healthy.length === 0) return [...candidates];
  if (!healthy.includes(primary)) healthy.push(primary);
  return healthy;
}

/**
 * Count a pre-flight failure — anything thrown before `execute()` can report
 * its own outcome, including model resolution, modality validation and session
 * creation.
 */
function recordPreflightFailure(deps: CompletionDeps, request: InternalRequest, model: string, error: unknown): void {
  recordCompletionFailure(deps, request, model, toApiError(error, "OpenCode completion failed."));
}

/** Count a turn that failed before `execute()` could report its own outcome. */
function recordCompletionFailure(
  deps: CompletionDeps,
  request: InternalRequest,
  model: string,
  error: ApiError,
): void {
  deps.metrics.completions.inc({
    surface: request.surface,
    model,
    stream: String(request.stream),
    finish_reason: "error",
    error_code: metricErrorCode(error.code, deps.log),
  });
}

/**
 * Closed set of `error_code` label values, so a chatty or compromised upstream
 * cannot grow the prom-client registry without bound (`docs/ARCHITECTURE.md`
 * §4.3 promises a bounded label).
 */
const COMPLETION_ERROR_CODES: readonly string[] = [
  // Gateway error codes (`ApiError.code`).
  "invalid_request",
  "unsupported_parameter",
  "unsupported_file_reference",
  "unsupported_modality",
  "invalid_attachment",
  "attachment_omitted",
  "attachment_download_failed",
  "attachment_too_large",
  "attachment_not_found",
  "attachment_path_forbidden",
  "remote_media_disabled",
  "local_files_disabled",
  "private_media_blocked",
  "model_not_found",
  "model_disabled",
  "rate_limit_exceeded",
  "request_cancelled",
  "metrics_disabled",
  "event_stream_unavailable",
  "event_stream_lost",
  "upstream_unauthorized",
  "upstream_invalid_json",
  "upstream_timeout",
  "upstream_unreachable",
  "upstream_unavailable",
  // Provider codes documented in `docs/API.md` and `docs/ARCHITECTURE.md` §2.
  "provider.free-limit",
  "provider.rate-limit",
  "provider.unavailable",
  "provider.not-found",
  "provider.error",
  "overloaded_error",
  // The `ApiError.kind` values, used whenever a caller did not set an explicit code.
  "invalid_request_error",
  "authentication_error",
  "permission_error",
  "not_found_error",
  "rate_limit_error",
  "upstream_error",
  "timeout_error",
  "internal_error",
  "not_implemented_error",
];

const COMPLETION_ERROR_CODE_SET: ReadonlySet<string> = new Set(COMPLETION_ERROR_CODES);
const OTHER_ERROR_CODE = "other";
const HTTP_STATUS_CODE = /^http_\d{3}$/;

/**
 * Map an `ApiError.code` onto a bounded `error_code` label.
 *
 * The code is copied verbatim from upstream payloads (`record.type` / `_tag`)
 * in several paths, so anything outside the allow-list becomes `"other"` and
 * the raw value is logged at debug level instead of becoming a time series.
 * An empty code (a successful turn) is passed through unchanged.
 */
function metricErrorCode(code: string, log: Logger): string {
  if (code === "") return code;
  if (COMPLETION_ERROR_CODE_SET.has(code) || HTTP_STATUS_CODE.test(code)) return code;
  log.debug({ code }, "unmapped upstream error code reported as other");
  return OTHER_ERROR_CODE;
}

export interface CompletionAggregator {
  /** Fold one normalised completion event into the aggregate. */
  apply(event: CompletionEvent): void;
  /** Snapshot of the aggregate after the events applied so far. */
  result(): CollectedCompletion;
}

/**
 * Pure event consumer shared by `collectCompletion()` and the unit-test helper.
 *
 * Both paths used to maintain their own switch over `CompletionEvent`, so a new
 * event field could reach one and silently miss the other. Keeping the fold here
 * makes the buffered collector, the scripted test helper and the pure event-list
 * aggregator byte-for-byte identical.
 */
export function createCompletionAggregator(
  request: InternalRequest,
  defaultAgent: string,
): CompletionAggregator {
  const result: CollectedCompletion = {
    text: "",
    reasoning: "",
    calls: [],
    finishReason: "stop",
    usage: { ...EMPTY_USAGE },
    sessionId: "",
    messageId: "",
    model: request.model,
    agent: request.agent ?? defaultAgent,
    reasoningEnabled: false,
    reusedSession: false,
    nativeTools: [],
    outputOrder: [],
  };
  let sawTextOutput = false;
  let sawReasoningOutput = false;

  const apply = (event: CompletionEvent): void => {
    switch (event.kind) {
      case "start":
        result.sessionId = event.sessionId;
        result.messageId = event.messageId;
        result.model = event.model;
        result.agent = event.agent ?? result.agent;
        result.variant = event.variant;
        result.reasoningEnabled = event.reasoningEnabled;
        result.reusedSession = event.reusedSession;
        result.note = event.note;
        if (event.fallbackFrom !== undefined) result.fallbackFrom = event.fallbackFrom;
        if (event.fallbackAttempts !== undefined) result.fallbackAttempts = event.fallbackAttempts;
        break;
      case "text_delta":
        if (event.text.length > 0 && !sawTextOutput) {
          sawTextOutput = true;
          result.outputOrder?.push("text");
        }
        result.text += event.text;
        break;
      case "text_end":
        // A provider may deliver the consolidated text instead of (or in
        // addition to) deltas. Adopt it only when it is longer than what the
        // deltas accumulated — the same rule the Responses stream applies — so a
        // step-level snapshot never truncates the buffered answer and the
        // `finalise()` echo of the deltas is a no-op.
        if (event.text.length > result.text.length) {
          if (!sawTextOutput) {
            sawTextOutput = true;
            result.outputOrder?.push("text");
          }
          result.text = event.text;
        }
        break;
      case "reasoning_delta":
        if (event.text.length > 0 && !sawReasoningOutput) {
          sawReasoningOutput = true;
          result.outputOrder?.push("reasoning");
        }
        result.reasoning += event.text;
        break;
      case "reasoning_end":
        if (event.text.length > result.reasoning.length) {
          if (!sawReasoningOutput) {
            sawReasoningOutput = true;
            result.outputOrder?.push("reasoning");
          }
          result.reasoning = event.text;
        }
        break;
      case "tool_calls":
        result.calls.push(...event.calls);
        break;
      case "native_tool":
        result.nativeTools.push(event.activity);
        break;
      case "usage":
        result.usage = event.usage;
        break;
      case "end":
        result.finishReason = event.finishReason;
        result.usage = event.usage;
        result.messageId = event.messageId || result.messageId;
        if (event.cost !== undefined) result.cost = event.cost;
        break;
      case "error":
        throw event.error;
      default:
        break;
    }
  };

  return { apply, result: () => result };
}

/** Aggregate a complete event list without driving the completion runner. */
export function aggregateCompletionEvents(
  request: InternalRequest,
  events: Iterable<CompletionEvent>,
  defaultAgent: string,
): CollectedCompletion {
  const aggregator = createCompletionAggregator(request, defaultAgent);
  for (const event of events) aggregator.apply(event);
  return aggregator.result();
}

/** Run a completion and aggregate the events into a single response. */
export async function collectCompletion(
  request: InternalRequest,
  deps: CompletionDeps,
  options: CompletionOptions = {},
): Promise<CollectedCompletion> {
  const aggregator = createCompletionAggregator(request, deps.config.agent);
  for await (const event of runCompletion(request, deps, options)) {
    aggregator.apply(event);
  }

  return aggregator.result();
}

async function prepare(
  resolved: ResolvedModel,
  request: InternalRequest,
  deps: CompletionDeps,
  agent: string,
  options: { forceFresh: boolean; signal?: AbortSignal },
): Promise<Prepared> {
  const { client, config, models, sessions } = deps;

  const modelInfo = resolved.info;
  const variants = models.variantsOf(modelInfo);
  const decision = resolveVariant({
    available: variants,
    reasoning: request.reasoning,
    explicitVariant: request.variant,
    mode: config.reasoningDefault,
  });

  validateAttachments(request, modelInfo, models);

  const bridge = createToolBridge(request.tools, request.toolChoice, {
    parallelToolCalls: request.parallelToolCalls,
  });
  // Containment is a property of the request, not of the bridge: a caller that
  // declares tools but disables them for this turn (`tool_choice: "none"`) still
  // gets a session whose built-in tools are denied. A request that declares no
  // tools keeps the unrestricted agent.
  const denyNativeTools = request.tools.length > 0;
  const permissionProfile = permissionProfileFor(config, denyNativeTools);
  const permissions = permissionsFor(config, denyNativeTools);
  const toolsHash = hashTools(request.tools);
  const acquire = sessions.acquire({
    key: request.conversationKey,
    fresh: options.forceFresh,
    model: resolved.canonical,
    agent,
    variant: decision.variant,
    messages: request.messages,
    toolsHash,
    permissionProfile,
  });

  const key = acquire.key;
  const possibleLeftovers = acquire.possibleLeftovers === true;
  const previousMessageIds = acquire.previousMessageIds ?? [];
  // The store computed this on every turn and nothing read it, so a sticky cache
  // that silently stopped matching could not be diagnosed from the gateway.
  deps.metrics.sessionCacheLookups.inc({ result: acquire.reason });

  let sessionId = acquire.sessionId;
  let reused = acquire.reused && !options.forceFresh;
  try {
    if (!reused || !sessionId) {
      const created = await client.createSession(
        {
          model: {
            providerID: resolved.providerID,
            id: resolved.modelID,
            // `default` is the implicit provider default and is never advertised
            // by the catalogue (`docs/ARCHITECTURE.md` §2), so sending it would
            // name a variant the upstream never offered. Omitting the field is
            // how "use the provider default" is expressed on the wire.
            ...(decision.variant && decision.variant !== DEFAULT_VARIANT ? { variant: decision.variant } : {}),
          },
          agent,
          title: deriveTitle(request.messages),
          location: { directory: config.workdir },
          metadata: { gateway: "opencode-api", surface: request.surface },
          ...(permissions ? { permissions: permissions as never } : {}),
        },
        { ...(options.signal ? { signal: options.signal } : {}) },
      );
      sessionId = created.id;
      reused = false;
    }

    const { text, files } = buildPrompt(acquire.pending, bridge, request.responseFormat, config);

    return {
      request,
      resolved: { canonical: resolved.canonical, providerID: resolved.providerID, modelID: resolved.modelID },
      modelInfo,
      decision,
      bridge,
      agent,
      sessionId,
      reused,
      promptText: text,
      promptFiles: files,
      key,
      permissionProfile,
      toolsHash,
      possibleLeftovers,
      previousMessageIds,
    };
  } catch (error) {
    // `acquire()` already reserved the record when it reused a session. Anything
    // that fails before `execute()` runs would otherwise leave it `busy: true`
    // until the sweeper reclaims it.
    if (reused && sessionId) sessions.release(acquire.key, sessionId, false);
    throw error;
  }
}

/**
 * How long a turn keeps waiting for a terminal event after the upstream event
 * stream reconnected, when the loaded configuration does not say.
 *
 * The frames inside the gap are gone for good, so the wait is bounded: a terminal
 * event that arrives inside the window still completes the turn normally. When
 * it expires, `execute()` makes one bounded best-effort `getMessages()` call to
 * recover a provably terminal assistant message before falling back to the
 * explicit interrupt plus `event_stream_lost` failure.
 * `Config.eventGraceMs` (`OPENCODE_EVENT_GRACE_MS`) is the configured value;
 * this is only the fallback for a partial config object that never went through
 * `loadConfig()`.
 */
const DEFAULT_STREAM_GAP_GRACE_MS = 5_000;

/**
 * Upper bound on the best-effort session-message reconciliation attempted when
 * the gap grace window expires. The wait is capped by the remaining request
 * budget but never drops below a short floor, so a turn whose budget just
 * elapsed can still prove its terminal state.
 */
const RECONCILE_TIMEOUT_MS = 2_000;
const RECONCILE_MIN_TIMEOUT_MS = 250;

/**
 * Frames a single completion may hold for a consumer that stopped reading.
 *
 * The queue exists because the shared event hub pushes frames while the consumer
 * is between `next()` calls; a consumer parked on a slow client would otherwise
 * let the hub grow the heap at the upstream frame rate. Above this bound the turn
 * fails through the existing `event_stream_lost` path, because a frame that is
 * not queued leaves a gap in the same way a reconnect does. The bound is far
 * above any legitimate burst (a step's deltas are drained between frames), so a
 * healthy turn never reaches it.
 */
export const MAX_QUEUED_EVENTS = 10_000;

/**
 * Lowest value that can plausibly be an epoch-millisecond stamp.
 *
 * The envelope's `created` is optional and its unit is not part of the frozen
 * contract, so it is only used for ordering when it is recognisably epoch
 * milliseconds. A seconds-based or duration-like value must never be compared
 * against `Date.now()`, or every frame of a turn would look like it predates the
 * turn and be dropped.
 */
const EPOCH_MS_FLOOR = 1_000_000_000_000;

/**
 * Event types that can only *end* a turn, and that a previous turn can emit too.
 *
 * Used by the consume loop's ownership guard: such a frame is held until a frame
 * that can only belong to a running turn signals that this turn has started,
 * because the `created` ordering check cannot attribute an unorderable frame.
 * `session.step.ended`/`session.step.failed` belong here as well: the terminal
 * finishes (`stop`, `length`, `content-filter`, `error`) are produced by the last
 * step of the *previous* turn, and a genuine next step is always announced by a
 * `session.step.started` frame first — which is not in this set, so it both
 * starts the turn and releases the hold.
 */
function isTerminalOnlyFrame(type: string): boolean {
  switch (type) {
    case "session.execution.succeeded":
    case "session.execution.failed":
    case "session.execution.interrupted":
    case "session.execution.stopped":
    case "session.idle":
    case "session.step.ended":
    case "session.step.failed":
      return true;
    default:
      return false;
  }
}

async function* execute(
  prepared: Prepared,
  deps: CompletionDeps,
  options: CompletionOptions,
): AsyncGenerator<CompletionEvent> {
  const { client, events, sessions, config, log, metrics } = deps;
  const { sessionId, key, bridge } = prepared;

  const queue = new EventQueue(config.queueMaxEvents);
  const unsubscribe = events.subscribe(sessionId, (event) => queue.push(event));
  /**
   * True once the prompt POST has resolved.
   *
   * The subscription opens *before* the prompt, so a reconnect that fires while
   * that POST is still in flight belongs to the global stream's own lifecycle and
   * not to this turn: nothing has been asked of the upstream yet, so no frame of
   * this turn can have been lost.
   */
  let promptIssued = false;
  /** True once a frame of this turn has been accepted off the queue. */
  let sawFrame = false;
  /**
   * Frames from an early-finalised previous turn may still be in flight. Until
   * one frame is attributable to this turn, drop unorderable leftovers instead
   * of prepending them to the new answer.
   */
  let leftoverGuard = prepared.reused && prepared.possibleLeftovers;
  const previousMessageIds = new Set(prepared.previousMessageIds);
  const turnMessageIds = new Set<string>();
  /** Assistant message ids whose step usage/cost was already accounted. */
  const endedMessageIds = new Set<string>();
  /** True when finalise() runs before the upstream's turn-level terminal. */
  let earlyFinalise = false;
  // A reconnect means the frames inside the gap were dropped, so this turn can no
  // longer be trusted to reach a terminal event. Record the gap and bound the
  // wait in the loop below; at expiry the loop attempts to prove the terminal
  // state from session messages before it fails the turn.
  //
  // The gap is only recorded once the turn has something to lose. An unguarded
  // flag armed the gap on any reconnect of the global `/api/event` stream — even
  // one that happened while `POST /api/session/{id}/prompt` was in flight — and
  // then failed a healthy turn with `503 event_stream_lost` after the grace
  // window although not a single frame of that turn had been delivered.
  let streamGap = false;
  let gapReconcileAttempted = false;
  const offReconnect = events.onReconnect(() => {
    if (promptIssued && sawFrame) streamGap = true;
  });
  let sessionSettled = false;

  /**
   * Count one terminal outcome.
   *
   * `finish_reason` alone cannot describe a failure (the `FinishReason` set has a
   * single `"error"` member), so the bounded error code travels in its own
   * dimension; error messages never become a label value.
   */
  const recordOutcome = (finishReason: FinishReason, errorCode = ""): void => {
    outcomeSettled = true;
    metrics.completions.inc({
      surface: prepared.request.surface,
      model: prepared.resolved.canonical,
      stream: String(prepared.request.stream),
      finish_reason: finishReason,
      // `errorCode` is an `ApiError.code`, which several paths copy verbatim
      // from the upstream payload (`record.type` / `_tag`); the label is closed
      // so a chatty upstream cannot grow the registry without bound.
      error_code: metricErrorCode(errorCode, log),
    });
  };
  const recordError = (error: ApiError): void => {
    recordOutcome("error", error.code);
  };
  /** True once some path counted a `completions_total` outcome for this turn. */
  let outcomeSettled = false;
  /** True when the generator is unwinding through a throw, not an abandonment. */
  let threw = false;
  /**
   * Token and spend accumulators of the turn.
   *
   * Declared outside the `try` that follows so the `finally` can publish the
   * usage of a turn that was abandoned without a throw (`tokensRecorded` makes
   * the publication idempotent across `finalise()` and the failure exits).
   */
  let usage: Usage = { ...EMPTY_USAGE };
  /** Provider cost summed over the steps of this turn, when any step reported one. */
  let totalCost = 0;
  /**
   * True once any `session.step.ended` carried a numeric `cost`, including `0`.
   *
   * `totalCost > 0` cannot tell "free" from "unknown", so the event field is
   * gated on this flag while the Prometheus counter stays positive-only.
   */
  let costReported = false;
  let tokensRecorded = false;
  /**
   * Publish the accumulated token counts.
   *
   * Called by `finalise()`, by every failure exit (through
   * `recordTokenUsageThenError`) and by the `finally` for an abandoned turn: a
   * step that burned tokens and then failed still cost the provider, so its
   * usage must reach `tokens_total` instead of disappearing with the error.
   * `tokensRecorded` keeps the publication idempotent, because `finalise()` can
   * itself be interrupted by a consumer that stops iterating.
   */
  const recordTokenUsage = (): void => {
    if (tokensRecorded) return;
    tokensRecorded = true;
    metrics.tokens.inc({ model: prepared.resolved.canonical, direction: "input" }, usage.inputTokens);
    metrics.tokens.inc({ model: prepared.resolved.canonical, direction: "output" }, usage.outputTokens);
    if (usage.reasoningTokens > 0) {
      metrics.tokens.inc({ model: prepared.resolved.canonical, direction: "reasoning" }, usage.reasoningTokens);
    }
    if (usage.cacheReadTokens > 0) {
      metrics.tokens.inc({ model: prepared.resolved.canonical, direction: "cache_read" }, usage.cacheReadTokens);
    }
    if (usage.cacheWriteTokens > 0) {
      metrics.tokens.inc({ model: prepared.resolved.canonical, direction: "cache_write" }, usage.cacheWriteTokens);
    }
    // Spend the provider reported for the steps that ran. A failed turn still
    // cost the provider, so this is recorded on the same paths as the tokens.
    if (totalCost > 0) metrics.cost.inc({ model: prepared.resolved.canonical }, totalCost);
  };

  try {
    if (!(await events.ensureConnected(5_000))) {
      // Without the event stream there is nowhere for the turn's events to
      // arrive, so fail before spending an upstream (billed) turn. The `finally`
      // below releases the session slot.
      throw ApiError.unavailable("OpenCode event stream is not connected.", {
        code: "event_stream_unavailable",
      });
    }

    // The caller may have gone away while the hub was connecting. Aborting here
    // keeps an already-cancelled request from starting (and billing) a turn; the
    // prompt below carries the same signal, so a disconnect during the request
    // is not waited out for the full upstream timeout either.
    if (options.signal?.aborted === true) {
      throw abortError(options.signal);
    }

    // The turn boundary: every event the upstream creates after this instant
    // belongs to this turn. The subscription above was opened before the prompt,
    // so a leftover frame from the previous turn on the same sticky session can
    // already be sitting in the queue (see the staleness check in the loop).
    const turnFloor = Date.now();

    await client.prompt(sessionId, prepared.promptText, prepared.promptFiles, {
      ...(options.signal ? { signal: options.signal } : {}),
    });
    // From here on the upstream has been asked for a turn, so a later reconnect
    // of the global stream may have dropped one of this turn's frames.
    promptIssued = true;

    // Emitted only once the prompt was accepted. A sticky session that vanished
    // upstream makes `prompt()` throw, the caller replays on a fresh session, and
    // the old position of this yield produced a `start` for a turn that never ran
    // (a second `message_start` on `/v1/messages`, a mixed session identity on
    // `/v1/responses`). Now the single `start` names the session that answered.
    yield {
      kind: "start",
      sessionId,
      messageId: "",
      model: prepared.resolved.canonical,
      ...(prepared.decision.variant ? { variant: prepared.decision.variant } : {}),
      agent: prepared.agent,
      reusedSession: prepared.reused,
      reasoningEnabled: prepared.decision.reasoningEnabled,
      ...(prepared.decision.note ? { note: prepared.decision.note } : {}),
    };

    // The bridge filter is per step: `session.text.ended` is step-scoped, so the
    // state it holds (`#pending` lookahead, an open envelope) is flushed there and
    // recreated on `session.step.started` below.
    let filter = bridge.active ? bridge.createFilter() : undefined;
    const singleStep = bridge.active;
    const collectedText: string[] = [];
    const collectedReasoning: string[] = [];
    /**
     * Cached join of the collected text/reasoning, invalidated on every append.
     *
     * `session.text.ended` echoes the whole answer as a consolidated snapshot, so a
     * turn with many steps re-joined the growing array once per step: measured
     * 43.7 ms of pure joining for a 3.5 MiB answer over 200 snapshots, against
     * 0.04 ms when the string is kept incrementally. The cached value is invalidated
     * rather than rebuilt, so a turn that never emits a snapshot pays nothing.
     */
    let collectedTextCache: string | undefined;
    let collectedReasoningCache: string | undefined;
    const appendCollectedText = (delta: string): void => {
      collectedText.push(delta);
      collectedTextCache = undefined;
    };
    const appendCollectedReasoning = (delta: string): void => {
      collectedReasoning.push(delta);
      collectedReasoningCache = undefined;
    };
    const collectedTextSoFar = (): string => (collectedTextCache ??= collectedText.join(""));
    const collectedReasoningSoFar = (): string => (collectedReasoningCache ??= collectedReasoning.join(""));
    const nativeTools: NativeToolActivity[] = [];
    /**
     * Tool id → last known name, filled by `session.tool.input.started` (the only
     * event that carries a name). `nativeTools` used to be scanned backwards for
     * every `called`/`success`/`failed` frame, which made a turn with k native
     * tools cost O(k²) comparisons; the array is still kept for the `x_opencode`
     * payload every surface copies out.
     */
    const toolNames = new Map<string, string>();
    /** Keys of native tool activity already emitted, used to recover only unseen parts. */
    const nativeToolEvents = new Set<string>();
    tokensRecorded = false;
    /**
     * Publish the usage of a turn that ends in an error.
     *
     * `finalise()` is the only other caller, so every failure exit used to drop
     * the tokens and the provider cost a *completed* step had already reported:
     * a step that burns tokens and then fails was still billed, and the
     * `session.step.failed` branch honoured that while the timeout, gap, overflow
     * and abort exits did not. The call sits before the `yield` on purpose — a
     * consumer that stops iterating closes the generator at the error event, so a
     * call placed after it would be skipped.
     */
    const recordTokenUsageThenError = (error: ApiError): void => {
      if (!tokensRecorded) recordTokenUsage();
      recordError(error);
    };
    const terminalErrorEvent = (error: ApiError): Extract<CompletionEvent, { kind: "error" }> => ({
      kind: "error",
      error,
      usage: { ...usage },
      ...(costReported ? { cost: totalCost } : {}),
    });
    let messageId = "";
    let finishReason: FinishReason = "stop";
    let rawFinish: string | undefined;
    let sawText = false;
    let stepCount = 0;
    let bridgedToolCalls = 0;
    /**
     * True once a frame that can only belong to a *running* turn has arrived.
     *
     * Set by the consume loop before dispatch. `sawFrame` cannot serve this
     * purpose: it flips for every non-stale frame, including one that only ends a
     * turn and that a previous turn could have emitted.
     */
    let sawTurnOwnedFrame = false;
    /** A frame that only ends a turn, held until the turn is proven to have started. */
    let heldTerminal: OpencodeEvent | undefined;
    /**
     * Text of the *current step* that has already been delivered as a delta.
     *
     * `session.text.ended` carries the text of one step, not of the turn, so it
     * is reconciled against this per-step figure rather than against the whole
     * answer: a step that delivered no deltas contributes its snapshot through
     * the delta channel, and a step whose snapshot is longer than its deltas
     * contributes only the unseen tail. Treating the step snapshot as cumulative
     * turn text emitted `ab` + `efg` where the answer was `abcdefg`, and the
     * `stop` filter — which only sees what the delta channel emits — never saw a
     * delimiter that straddled the boundary.
     */
    let stepText = "";
    let stepReasoning = "";
    /**
     * Bridged tool calls this step already delivered through the delta channel.
     *
     * The dedup used to be a turn-scoped `bridgedToolCalls === 0`, so an envelope
     * recovered from a later step was discarded while its body was still stripped
     * from the text: the call vanished and the turn still reported `tool_calls`.
     */
    let stepCalls = 0;
    // Both deadlines are anchored at `turnFloor`, not at "after the prompt
    // returned": `OPENCODE_REQUEST_TIMEOUT_MS` is documented as the wall-clock
    // budget for one turn, so a slow prompt must not buy a second full budget.
    const deadline = turnFloor + config.upstreamRequestTimeoutMs;
    let firstTokenDeadline = turnFloor + config.upstreamFirstTokenTimeoutMs;
    let gapDeadline: number | undefined;

    /**
     * Restart the first-token watchdog.
     *
     * The watchdog bounds a *silent* upstream, not an unproductive one: a
     * request that declares no client tools keeps the unrestricted agent, so a
     * long native `bash`/`webfetch` step emits `session.tool.*` frames and no
     * text, and killing that turn with "produced no output" was factually wrong.
     * `sawText` is deliberately left alone, so a model that hangs right after
     * `session.step.started` — liveness once, then silence — is still bounded.
     */
    const refreshFirstTokenDeadline = (): void => {
      firstTokenDeadline = Date.now() + config.upstreamFirstTokenTimeoutMs;
    };

    /**
     * Best-effort recovery from `GET /api/session/{id}/message` after a gap.
     *
     * The event stream is volatile, but the terminal assistant message remains
     * queryable. A turn is recovered only when the last assistant message that
     * belongs to it is provably terminal: either its id was already observed in
     * this turn, or its `time.created` is an epoch-millisecond value at or after
     * `turnFloor`. Anything else keeps the existing interrupt plus
     * `event_stream_lost` failure path.
     */
    const recoverFromGap = async (): Promise<
      { events: CompletionEvent[]; error?: ApiError } | undefined
    > => {
      const remaining = deadline - Date.now();
      const timeoutMs = Math.max(
        1,
        Math.min(RECONCILE_TIMEOUT_MS, Math.max(remaining, RECONCILE_MIN_TIMEOUT_MS)),
      );
      let messages: OpencodeMessage[];
      try {
        const request = client.getMessages(sessionId, {
          timeoutMs,
          ...(options.signal === undefined ? {} : { signal: options.signal }),
        });
        messages = await withBoundedTimeout(request, timeoutMs, "session message reconciliation");
      } catch (error) {
        log.debug(
          { sessionId, err: error instanceof Error ? error.message : String(error) },
          "could not reconcile a gapped turn from session messages",
        );
        return undefined;
      }
      if (!Array.isArray(messages)) return undefined;

      /** Assistant messages that can be attributed to this turn, in list order. */
      const belonging: OpencodeAssistantMessage[] = [];
      for (const raw of messages) {
        if (typeof raw !== "object" || raw === null) continue;
        const candidate = raw as Partial<OpencodeAssistantMessage> & { type?: unknown };
        if (candidate.type !== "assistant" || typeof candidate.id !== "string" || candidate.id === "") continue;
        const created = candidate.time?.created;
        const hasSaneEpoch =
          typeof created === "number" && Number.isFinite(created) && created >= EPOCH_MS_FLOOR;
        if (!turnMessageIds.has(candidate.id) && !(hasSaneEpoch && created >= turnFloor)) continue;
        belonging.push(candidate as OpencodeAssistantMessage);
      }
      const message = belonging.at(-1);
      if (message === undefined) return undefined;

      const completed = message.time?.completed;
      const terminal =
        (typeof message.finish === "string" && message.finish.length > 0) ||
        (typeof completed === "number" && Number.isFinite(completed)) ||
        message.error !== undefined;
      if (!terminal) return undefined;

      const parts = Array.isArray(message.content) ? message.content : [];
      let rawText = "";
      let rawReasoning = "";
      const toolParts: Array<{ id: string; name: string; state: Record<string, unknown> }> = [];
      for (const part of parts) {
        if (typeof part !== "object" || part === null) continue;
        const record = part as unknown as Record<string, unknown>;
        if (record["type"] === "text" && typeof record["text"] === "string") {
          rawText += record["text"];
        } else if (record["type"] === "reasoning" && typeof record["text"] === "string") {
          rawReasoning += record["text"];
        } else if (record["type"] === "tool") {
          const id = stringValue(record["id"]);
          if (id === "") continue;
          const rawState = record["state"];
          toolParts.push({
            id,
            name: stringValue(record["name"]),
            state: typeof rawState === "object" && rawState !== null ? (rawState as Record<string, unknown>) : {},
          });
        }
      }

      // The consolidated message is authoritative, exactly like a non-empty
      // `session.text.ended` snapshot: discard the streaming filter's held
      // lookahead so `finalise()` cannot replay it after the recovered text.
      if (bridge.active && filter) filter = bridge.createFilter();
      let visibleText = rawText;
      let freshCalls: ToolCall[] = [];
      if (bridge.active) {
        const parsed = bridge.parse(rawText);
        visibleText = parsed.text;
        freshCalls = parsed.calls.slice(stepCalls);
      }
      const unseenText = unseenStepText(visibleText, stepText);
      const unseenReasoning = unseenStepText(rawReasoning, stepReasoning);

      const events: CompletionEvent[] = [];
      if (freshCalls.length > 0) {
        bridgedToolCalls += freshCalls.length;
        stepCalls += freshCalls.length;
        events.push({ kind: "tool_calls", calls: freshCalls });
      }
      if (unseenText.length > 0) {
        appendCollectedText(unseenText);
        stepText += unseenText;
        sawText = true;
        refreshFirstTokenDeadline();
        events.push({ kind: "text_delta", text: unseenText, ordinal: 0 });
      }
      if (unseenReasoning.length > 0) {
        appendCollectedReasoning(unseenReasoning);
        stepReasoning += unseenReasoning;
        sawText = true;
        refreshFirstTokenDeadline();
        if (prepared.decision.reasoningEnabled) {
          events.push({ kind: "reasoning_delta", text: unseenReasoning, ordinal: 0 });
        }
      }

      const recoverNativeTool = (activity: NativeToolActivity): void => {
        const key = `${activity.id}\u0000${activity.status}`;
        if (nativeToolEvents.has(key)) return;
        nativeToolEvents.add(key);
        if (activity.status === "started") nativeTools.push(activity);
        events.push({ kind: "native_tool", activity });
      };
      for (const part of toolParts) {
        const name = part.name !== "" ? part.name : (toolNames.get(part.id) ?? "");
        if (name !== "") toolNames.set(part.id, name);
        recoverNativeTool({ id: part.id, name, status: "started" });
        const input = part.state["input"];
        const status = stringValue(part.state["status"]).toLowerCase();
        const succeeded = status === "completed" || status === "complete" || status === "succeeded" || status === "success";
        const failed = status === "error" || status === "failed" || status === "failure";
        if (input !== undefined || (!succeeded && !failed)) {
          recoverNativeTool({
            id: part.id,
            name,
            status: "called",
            ...(input === undefined ? {} : { input }),
          });
        }
        if (succeeded) {
          recoverNativeTool({ id: part.id, name, status: "succeeded" });
        } else if (failed) {
          recoverNativeTool({
            id: part.id,
            name,
            status: "failed",
            error: structuredErrorMessage(part.state["error"]),
          });
        }
      }

      if (!endedMessageIds.has(message.id) && message.tokens !== undefined) {
        usage = addUsage(usage, toUsage(message.tokens));
        events.push({ kind: "usage", usage });
      }
      if (
        !endedMessageIds.has(message.id) &&
        typeof message.cost === "number" &&
        Number.isFinite(message.cost)
      ) {
        costReported = true;
        totalCost += message.cost;
      }
      // The terminal message is authoritative for the recovered turn's id.
      messageId = message.id;
      turnMessageIds.add(message.id);
      if (typeof message.finish === "string" && message.finish.length > 0) {
        finishReason = mapFinish(message.finish);
      }
      if (typeof message.rawFinish === "string" && message.rawFinish.length > 0) {
        rawFinish = message.rawFinish;
      }
      log.info(
        {
          sessionId,
          messageId: message.id,
          recoveredText: unseenText.length,
          recoveredReasoning: unseenReasoning.length,
          recoveredCalls: freshCalls.length,
        },
        "recovered terminal turn from session messages after an event-stream gap",
      );
      if (message.error !== undefined) {
        return { events, error: structuredError(message.error) };
      }
      return { events };
    };

    /** The frame the current iteration dispatches: the pending one, or a held terminal. */
    let current: OpencodeEvent;

    for (;;) {
      const remaining = deadline - Date.now();
      if (streamGap) {
        // Anchor the grace window once, on the first iteration that observes the
        // gap: every frame inside it was lost, so waiting for the full request
        // budget (default 10 min) would either 504 or, worse, report a truncated
        // answer as a normal stop. `Math.min(remaining, …)` keeps a short global
        // budget authoritative, and the specific error wins over a generic timeout.
        // Once the grace expires, a bounded `getMessages()` reconciliation runs
        // before the interrupt/error fallback.
        const graceMs = config.eventGraceMs ?? DEFAULT_STREAM_GAP_GRACE_MS;
        const graceExpiry = gapDeadline ?? Date.now() + Math.min(Math.max(remaining, 0), graceMs);
        gapDeadline = graceExpiry;
        if (Date.now() >= graceExpiry && queue.pending === 0) {
          if (!gapReconcileAttempted) {
            gapReconcileAttempted = true;
            const recovered = await recoverFromGap();
            if (recovered !== undefined) {
              for (const event of recovered.events) yield event;
              if (recovered.error !== undefined) {
                recordTokenUsageThenError(recovered.error);
                yield terminalErrorEvent(recovered.error);
                return;
              }
              yield* finalise();
              return;
            }
            // A frame may have arrived while the reconciliation request was in
            // flight; process it (a late terminal frame still wins) instead of
            // failing with frames still queued.
            if (queue.pending > 0) continue;
          }
          await safeInterrupt(client, sessionId, log);
          const error = ApiError.unavailable("OpenCode event stream reconnected mid-turn; the response may be incomplete.", {
            code: "event_stream_lost",
          });
          recordTokenUsageThenError(error);
          yield terminalErrorEvent(error);
          return;
        }
      }
      if (remaining <= 0 && queue.pending === 0) {
        await safeInterrupt(client, sessionId, log);
        const error = ApiError.timeout("OpenCode did not finish the request in time.");
        recordTokenUsageThenError(error);
        yield terminalErrorEvent(error);
        return;
      }
      if (!sawText && Date.now() > firstTokenDeadline && queue.pending === 0) {
        await safeInterrupt(client, sessionId, log);
        const error = ApiError.timeout("OpenCode produced no output before the first-token timeout.");
        recordTokenUsageThenError(error);
        yield terminalErrorEvent(error);
        return;
      }

      const waitBudget = gapDeadline === undefined ? remaining : Math.min(remaining, gapDeadline - Date.now());
      const next = await queue.next(Math.min(Math.max(waitBudget, 0), 1_000), options.signal);
      if (queue.overflowed) {
        // The consumer fell more than `MAX_QUEUED_EVENTS` behind, so frames were
        // rejected instead of buffered. That leaves the same kind of hole a
        // reconnect does, and reporting a truncated answer as a normal stop is
        // not acceptable: fail loudly through the `event_stream_lost` path.
        await safeInterrupt(client, sessionId, log);
        const error = ApiError.unavailable("OpenCode event queue overflowed; the response may be incomplete.", {
          code: "event_stream_lost",
        });
        recordTokenUsageThenError(error);
        yield terminalErrorEvent(error);
        return;
      }
      if (next === "aborted") {
        await safeInterrupt(client, sessionId, log);
        const error = abortError(options.signal);
        recordTokenUsageThenError(error);
        yield terminalErrorEvent(error);
        return;
      }
      if (next === "timeout") continue;

      // A frame the upstream created before this turn's prompt belongs to an
      // earlier turn of the same session. This is checked before any ownership
      // state below: a stale non-terminal frame must never mark the new turn as
      // owned (which used to disarm the terminal hold for the leftover that
      // followed it).
      const stale =
        typeof next.created === "number" && next.created >= EPOCH_MS_FLOOR && next.created < turnFloor;
      if (stale) {
        metrics.eventFramesDropped.inc({ reason: "stale" });
        log.debug({ sessionId, type: next.type }, "dropping an event frame from an earlier turn");
        continue;
      }

      const nextMessageId =
        typeof (next.data as Record<string, unknown>)["assistantMessageID"] === "string"
          ? ((next.data as Record<string, unknown>)["assistantMessageID"] as string)
          : "";
      if (leftoverGuard) {
        const attributable =
          nextMessageId !== ""
            ? !previousMessageIds.has(nextMessageId)
            : typeof next.created === "number" && next.created >= EPOCH_MS_FLOOR;
        if (!attributable) {
          metrics.eventFramesDropped.inc({ reason: "stale" });
          log.debug({ sessionId, type: next.type }, "dropping a leftover frame from an early-finalised turn");
          continue;
        }
        leftoverGuard = false;
        if (!isTerminalOnlyFrame(next.type) || nextMessageId !== "") sawTurnOwnedFrame = true;
      }

      // A frame that can only *end* a turn is not enough to prove the frame
      // belongs to this turn. The stale check below is necessarily fail-open for
      // a frame with no usable `created` (the field is optional, and a
      // seconds-based value must keep its turn alive), so a previous turn's
      // terminal frame — still in flight because an interrupted turn keeps its
      // record committed for reuse — was otherwise accepted and finalised this
      // turn with empty text and `finishReason: "cancelled"`, i.e. a silently
      // wrong answer carrying a success status.
      //
      // So such a frame is held, not accepted, until a frame that can only belong
      // to a running turn arrives. The hold is then *discarded*, never replayed:
      // it arrived before this turn produced anything, so it belongs to whatever
      // came before — replaying it would finalise this turn on the very frame the
      // hold exists to reject. Only the frame types that signal the *end* of a
      // turn, and that a previous turn can therefore also emit, are held, so a
      // provider that answers with a terminal frame and nothing else is
      // unaffected: that frame is a `session.step.*` frame, which is not held.
      if (heldTerminal !== undefined && sawTurnOwnedFrame) {
        metrics.eventFramesDropped.inc({ reason: "stale" });
        log.debug(
          { sessionId, type: heldTerminal.type },
          "dropping an unattributable terminal frame from an earlier turn",
        );
        heldTerminal = undefined;
        current = next;
      } else if (!sawTurnOwnedFrame && isTerminalOnlyFrame(next.type)) {
        heldTerminal = next;
        continue;
      } else {
        sawTurnOwnedFrame = true;
        current = next;
      }

      const event = current;
      const data = event.data as Record<string, unknown>;
      const eventMessageId = typeof data["assistantMessageID"] === "string" ? data["assistantMessageID"] : undefined;

      // A frame of *this* turn is now in hand, so a reconnect can have cost
      // something: only from here is the gap worth failing the turn over. Stale
      // frames are excluded above because they are not part of this turn.
      sawFrame = true;
      if (eventMessageId && messageId === "") messageId = eventMessageId;
      if (eventMessageId) turnMessageIds.add(eventMessageId);

      switch (event.type) {
        case "session.step.started": {
          stepCount += 1;
          // A step that ended without a `session.text.ended` frame leaves the
          // partial-marker lookahead in the filter. Carrying it into the next step
          // mixed one step's text into the next step's reconciliation base, so the
          // next snapshot no longer matched its own deltas and its text was
          // dropped. Emit what is left (it belongs to the turn) and start the new
          // step with a clean filter.
          if (filter) {
            const carried = filter.finish();
            if (carried.text) {
              appendCollectedText(carried.text);
              yield { kind: "text_delta", text: carried.text, ordinal: 0 };
            }
            if (carried.calls.length > 0) {
              bridgedToolCalls += carried.calls.length;
              yield { kind: "tool_calls", calls: carried.calls };
            }
            filter = bridge.createFilter();
          }
          // Per-step reconciliation state: `session.text.ended` and
          // `session.reasoning.ended` are step-scoped frames.
          stepText = "";
          stepReasoning = "";
          stepCalls = 0;
          refreshFirstTokenDeadline();
          if (messageId === "" && typeof data["assistantMessageID"] === "string") {
            messageId = data["assistantMessageID"];
          }
          if (config.agentMaxSteps !== undefined && stepCount > config.agentMaxSteps) {
            log.warn({ sessionId, stepCount }, "agent step budget exhausted; ending the turn");
            // A budget cut-off is not a finished answer: without this the turn
            // was recorded and returned as a normal `stop`, so a truncated reply
            // looked complete to the client, the metrics and the session cache —
            // the same defect class already fixed for `session.execution.interrupted`.
            finishReason = "length";
            await safeInterrupt(client, sessionId, log);
            earlyFinalise = true;
            yield* finalise();
            return;
          }
          break;
        }

        case "session.text.delta": {
          const delta = typeof data["delta"] === "string" ? data["delta"] : "";
          if (delta === "") break;
          sawText = true;
          refreshFirstTokenDeadline();
          const ordinal = numberOrZero(data["ordinal"]);
          if (filter) {
            const forwarded = filter.push(delta);
            if (forwarded) {
              appendCollectedText(forwarded);
              stepText += forwarded;
              yield { kind: "text_delta", text: forwarded, ordinal };
            }
            const drained = filter.drainCalls();
            if (drained.length > 0) {
              bridgedToolCalls += drained.length;
              stepCalls += drained.length;
              yield { kind: "tool_calls", calls: drained };
            }
          } else {
            appendCollectedText(delta);
            stepText += delta;
            yield { kind: "text_delta", text: delta, ordinal };
          }
          break;
        }

        case "session.text.ended": {
          const raw = typeof data["text"] === "string" ? data["text"] : "";
          const ordinal = numberOrZero(data["ordinal"]);
          /** True when this snapshot itself delivered visible output. */
          let contributedOutput = false;
          // The consolidated step text is the *raw* upstream text, so on a
          // bridged turn it still contains the `[[OPENCODE_TOOL_CALL]]` envelope
          // that the deltas above were filtered for. Filter it through the same
          // turn-scoped bridge so both paths compare like with like.
          const parsed = bridge.active ? bridge.parse(raw) : undefined;
          const snapshot = parsed === undefined ? raw : parsed.text;
          if (filter) {
            if (raw.length === 0) {
              // Defensive fallback for a provider that sends an empty snapshot:
              // release whatever the streaming filter was still holding.
              const held = filter.finish();
              if (held.text) {
                appendCollectedText(held.text);
                stepText += held.text;
                contributedOutput = true;
                yield { kind: "text_delta", text: held.text, ordinal };
              }
              if (held.calls.length > 0) {
                bridgedToolCalls += held.calls.length;
                stepCalls += held.calls.length;
                contributedOutput = true;
                yield { kind: "tool_calls", calls: held.calls };
              }
            } else {
              // The complete snapshot is authoritative. Flushing the streaming
              // filter first turned an incomplete envelope into visible text
              // (`[[OPENCODE_TOOL_CALL]]…`) even when the snapshot completed it.
              // Drop the held lookahead state and reconcile against the snapshot.
              filter = bridge.createFilter();
            }
          }
          // A call this step has not already delivered through the delta channel.
          // A step that delivered its whole envelope through `session.text.ended`
          // contributes it here; a step whose calls the delta channel already
          // drained contributes nothing.
          const fresh = (parsed?.calls ?? []).slice(stepCalls);
          if (fresh.length > 0) {
            bridgedToolCalls += fresh.length;
            stepCalls += fresh.length;
            // A bridged call recovered only from the consolidated snapshot is
            // visible output too, so it must disarm the watchdog as well.
            contributedOutput = true;
            yield { kind: "tool_calls", calls: fresh };
          }
          const unseen = unseenStepText(snapshot, stepText);
          if (unseen.length > 0) {
            // Emitted through the delta channel, exactly like a provider delta, so
            // the stop filter, the bridge filter and every streamed surface treat
            // it identically to the buffered route.
            appendCollectedText(unseen);
            stepText += unseen;
            contributedOutput = true;
            yield { kind: "text_delta", text: unseen, ordinal };
          }
          if (contributedOutput) {
            // A delta-less step that delivers its whole answer in the
            // consolidated snapshot produced real output: disarm the
            // first-token watchdog exactly like a text delta does.
            sawText = true;
            refreshFirstTokenDeadline();
          }
          if (collectedText.length > 0) {
            // The turn-level snapshot is what every surface adopts when it is
            // longer than what it has already seen. Here it is by construction
            // equal, so this frame is a no-op for a consumer and keeps the
            // documented "consolidated text_end" identity available.
            yield {
              kind: "text_end",
              text: collectedTextSoFar(),
              ordinal,
              ...(messageId !== "" ? { messageId } : {}),
            };
          }
          break;
        }

        case "session.reasoning.delta": {
          const delta = typeof data["delta"] === "string" ? data["delta"] : "";
          if (delta === "") break;
          sawText = true;
          refreshFirstTokenDeadline();
          appendCollectedReasoning(delta);
          stepReasoning += delta;
          if (prepared.decision.reasoningEnabled) {
            yield { kind: "reasoning_delta", text: delta, ordinal: numberOrZero(data["ordinal"]) };
          }
          break;
        }

        case "session.reasoning.ended": {
          const snapshot = typeof data["text"] === "string" ? data["text"] : "";
          const unseen = unseenStepText(snapshot, stepReasoning);
          if (unseen.length > 0) {
            // Same rule as the text channel: a thinking summary that arrived only
            // through the consolidated event must reach the surfaces that key on
            // reasoning deltas, and a step snapshot must never be mistaken for the
            // turn's cumulative reasoning.
            appendCollectedReasoning(unseen);
            stepReasoning += unseen;
            sawText = true;
            refreshFirstTokenDeadline();
            if (prepared.decision.reasoningEnabled) {
              yield { kind: "reasoning_delta", text: unseen, ordinal: numberOrZero(data["ordinal"]) };
            }
          }
          if (prepared.decision.reasoningEnabled && collectedReasoning.length > 0) {
            yield {
              kind: "reasoning_end",
              text: collectedReasoningSoFar(),
              ordinal: numberOrZero(data["ordinal"]),
              ...(messageId !== "" ? { messageId } : {}),
            };
          }
          break;
        }

        case "session.tool.input.started": {
          refreshFirstTokenDeadline();
          const id = stringValue(data["id"]);
          const name = stringValue(data["name"]);
          if (name !== "") toolNames.set(id, name);
          nativeToolEvents.add(`${id}\u0000started`);
          const activity: NativeToolActivity = {
            id,
            name,
            status: "started",
          };
          nativeTools.push(activity);
          yield { kind: "native_tool", activity };
          break;
        }

        case "session.tool.called": {
          refreshFirstTokenDeadline();
          const id = stringValue(data["id"]);
          nativeToolEvents.add(`${id}\u0000called`);
          const activity: NativeToolActivity = {
            id,
            name: toolNames.get(id) ?? "",
            status: "called",
            input: data["input"],
          };
          yield { kind: "native_tool", activity };
          break;
        }

        case "session.tool.success": {
          refreshFirstTokenDeadline();
          const id = stringValue(data["id"]);
          nativeToolEvents.add(`${id}\u0000succeeded`);
          const activity: NativeToolActivity = {
            id,
            name: toolNames.get(id) ?? "",
            status: "succeeded",
          };
          yield { kind: "native_tool", activity };
          break;
        }

        case "session.tool.failed": {
          refreshFirstTokenDeadline();
          const id = stringValue(data["id"]);
          nativeToolEvents.add(`${id}\u0000failed`);
          const activity: NativeToolActivity = {
            id,
            name: toolNames.get(id) ?? "",
            status: "failed",
            error: structuredErrorMessage(data["error"]),
          };
          yield { kind: "native_tool", activity };
          break;
        }

        case "session.step.ended": {
          usage = addUsage(usage, toUsage(data["tokens"] as never));
          if (eventMessageId) endedMessageIds.add(eventMessageId);
          finishReason = mapFinish(data["finish"] as OpencodeFinish | undefined);
          rawFinish = typeof data["rawFinish"] === "string" ? data["rawFinish"] : undefined;
          if (typeof data["cost"] === "number" && Number.isFinite(data["cost"])) {
            costReported = true;
            totalCost += data["cost"];
          }
          yield { kind: "usage", usage };
          const nativeToolFinished = finishReason === "tool_calls";
          // A bridged turn may only end on the first step when a bridged tool
          // call was actually parsed. Otherwise (no call yet, or a native step)
          // keep consuming until `session.execution.*` / `session.idle`: later
          // steps can still carry the answer. The step budget, request deadline
          // and first-token deadline still bound the loop.
          if (singleStep && !nativeToolFinished && bridgedToolCalls > 0) {
            earlyFinalise = true;
            yield* finalise();
            return;
          }
          break;
        }

        case "session.step.failed": {
          usage = addUsage(usage, toUsage(data["tokens"] as never));
          const error = structuredError(data["error"]);
          recordTokenUsageThenError(error);
          yield terminalErrorEvent(error);
          return;
        }

        case "session.execution.failed": {
          const error = structuredError(data["error"]);
          recordTokenUsageThenError(error);
          yield terminalErrorEvent(error);
          return;
        }

        case "session.execution.interrupted": {
          // The upstream cancelled the turn (provider-side cancellation, or the
          // shared server cancelling the session). Falling through to `finalise()`
          // reported it as a normal `stop`, so the caller saw HTTP 200,
          // `stop_reason: end_turn` and a success in `completions_total` for an
          // answer that was cut short. `"cancelled"` is the `FinishReason` the
          // Anthropic surface keys `x_opencode.interrupted` on.
          finishReason = "cancelled";
          yield* finalise();
          return;
        }

        case "session.execution.succeeded":
        // `session.execution.stopped` is kept as a successful terminal: the
        // installed OpenCode 2.5.1 binary defines no such event (terminal
        // execution events are succeeded/failed/interrupted), and no supported
        // CLI has been observed emitting it with cancellation semantics. If a
        // future upstream uses it for a server-side stop, map it to `cancelled`
        // like `session.execution.interrupted`.
        case "session.execution.stopped":
        case "session.idle": {
          const outcome = event.type === "session.idle" ? stringValue(data["outcome"]) : "";
          if (outcome === "failed") {
            const error = structuredError(data["error"]);
            recordTokenUsageThenError(error);
            yield terminalErrorEvent(error);
            return;
          }
          // `session.idle` reports `interrupted` for a turn the server cancelled
          // without emitting `session.execution.interrupted`.
          if (outcome === "interrupted") finishReason = "cancelled";
          yield* finalise();
          return;
        }

        default:
          break;
      }

      async function* finalise(): AsyncGenerator<CompletionEvent> {
        if (sessionSettled) return;

        if (filter) {
          const tail = filter.finish();
          if (tail.text) {
            appendCollectedText(tail.text);
            yield { kind: "text_delta", text: tail.text, ordinal: 0 };
          }
          if (tail.calls.length > 0) {
            bridgedToolCalls += tail.calls.length;
            yield { kind: "tool_calls", calls: tail.calls };
          }
        }

        // Bridged tool calls always win: OpenAI and Anthropic clients decide how
        // to continue from `finish_reason`/`stop_reason`. A `tool-calls` finish
        // with no bridged call means the agent ran its own tool loop, which is
        // reported as a normal stop.
        if (bridgedToolCalls > 0) {
          finishReason = "tool_calls";
        } else if (finishReason === "tool_calls") {
          finishReason = "stop";
        }

        const text = collectedTextSoFar();
        const reasoning = collectedReasoningSoFar();
        // The assistant id travels on the consolidated frames too, exactly like the
        // step-scoped pair above: on a deltas-only turn this is the *only*
        // `text_end`/`reasoning_end` a streamed surface sees, so leaving it out
        // denied it the identifier the buffered aggregate gets from `end`.
        const consolidatedId = messageId !== "" ? { messageId } : {};
        if (text.length > 0) yield { kind: "text_end", text, ordinal: 0, ...consolidatedId };
        if (reasoning.length > 0 && prepared.decision.reasoningEnabled) {
          yield { kind: "reasoning_end", text: reasoning, ordinal: 0, ...consolidatedId };
        }

        recordOutcome(finishReason, finishReason === "error" ? "upstream_error" : "");
        // `sessionSettled` is only set after the `end` event below, and a
        // consumer that stops while this generator is yielding an earlier event
        // reaches `finally` without it — so guard the counters here as well as
        // in the `finally`, otherwise one completed turn can be counted twice.
        if (!tokensRecorded) recordTokenUsage();

        if (config.sessionCacheEnabled) {
          sessions.commit(key, sessionId, {
            model: prepared.resolved.canonical,
            agent: prepared.agent,
            variant: prepared.decision.variant,
            messages: prepared.request.messages,
            toolsHash: prepared.toolsHash,
            permissionProfile: prepared.permissionProfile,
            possibleLeftovers: earlyFinalise,
            lastMessageIds: [...turnMessageIds],
          });
        } else {
          // `acquire()` refuses every candidate while the cache is disabled, so
          // this session was created for this turn and nothing owns it: the
          // commit would fill the store (and `sessions.json`) that
          // `OPENCODE_SESSION_CACHE=false` is documented to bypass, and no
          // eviction hook would ever delete the upstream session. Best effort,
          // exactly like the failed-turn path below.
          void client.deleteSession(sessionId).catch((error: unknown) => {
            log.debug(
              { sessionId, err: error instanceof Error ? error.message : String(error) },
              "could not delete the upstream session of a cache-disabled turn",
            );
          });
        }

        // Set only after the session is settled — committed, or deleted on the
        // cache-disabled path: the flag is what tells the `finally` below that
        // the session slot is already settled. Setting it before the commit meant
        // that abandoning the generator inside one of the yields above skipped the
        // commit *and* the release, leaving the record `busy` until the sweeper
        // reclaimed it.
        sessionSettled = true;

        yield {
          kind: "end",
          finishReason,
          usage,
          messageId,
          ...(rawFinish ? { rawFinish } : {}),
          ...(costReported ? { cost: totalCost } : {}),
        };
      }
    }
  } catch (error) {
    // A throw is counted by `runCompletion()`'s own catch (a pre-flight or
    // execution failure has exactly one outcome); only a generator abandoned
    // without an exception reaches the `finally` below uncounted.
    threw = true;
    throw error;
  } finally {
    unsubscribe();
    offReconnect();
    if (!outcomeSettled && !threw) {
      // The consumer stopped iterating (a client disconnect the surfaces handled
      // without unwinding this generator). Release the slot *and* count the turn:
      // `docs/ARCHITECTURE.md` §4.3 promises an outcome for every exit, and an
      // abandoned turn used to be invisible in `completions_total`. Its tokens
      // must be visible for the same reason: the steps that ran were billed.
      if (!tokensRecorded) recordTokenUsage();
      recordOutcome("cancelled");
    }
    // The record is only cleared by `finalise()` when the turn completed. On any
    // other exit — abort, timeout, upstream failure, or the consumer abandoning
    // the generator — drop it, otherwise the record would stay `busy: true` and
    // every later request for that conversation would be forced onto a fresh
    // session (or, worse, blocked).
    if (!sessionSettled) sessions.release(key, sessionId, false);
    // A session created for this turn has no record to evict yet, so `release()`
    // above finds nothing and the eviction hook never fires. Without this the
    // upstream session outlives the failed turn for the life of `opencode serve`
    // — one orphan per failed first turn. Best-effort, after the interrupt paths
    // that already ran inside the loop; reused sessions keep being deleted by the
    // session-store eviction hook.
    if (!sessionSettled && !prepared.reused) {
      void client.deleteSession(sessionId).catch((error: unknown) => {
        log.debug(
          { sessionId, err: error instanceof Error ? error.message : String(error) },
          "could not delete the upstream session of a failed turn",
        );
      });
    }
  }
}

/**
 * Compose the prompt text handed to OpenCode.
 *
 * The trailing turn becomes the prompt body (so attachments line up with it) and
 * everything before it is replayed as a transcript.
 */
function buildPrompt(
  pending: InternalMessage[],
  bridge: ToolBridge,
  responseFormat: ResponseFormat | undefined,
  config: Config,
): { text: string; files: OpencodePromptFileAttachment[] } {
  const sections = renderPromptSections(pending, bridge, responseFormat);
  const messages = [...pending];
  const current = messages.pop();

  if (current && (current.role === "user" || current.role === "system" || current.role === "developer")) {
    sections.push(current.text);
  }

  const { files, omitted } = collectAttachments(pending, config);
  if (omitted.length > 0) {
    // Never forward an attachment that did not fit the combined budget; record
    // the omission in the prompt so the model knows something is missing.
    sections.push(
      `[attachments omitted: ${omitted.join(", ")} - the request exceeded the ` +
        `${config.maxAttachmentBytes}-byte combined attachment budget]`,
    );
  }

  const text = sections.filter((section) => section.trim().length > 0).join("\n\n");
  return { text: text.length > 0 ? text : "Continue.", files };
}

/**
 * Sections `buildPrompt()` prepends to the prompt, in prompt order.
 *
 * Exported so `POST /v1/messages/count_tokens` can size the prompt the gateway
 * will really send: the tool bridge, the rendered response format and the
 * replayed transcript are all part of it, and an estimate that ignored them
 * under-reported a `json_schema` by the size of the whole schema.
 */
export function renderPromptSections(
  pending: InternalMessage[],
  bridge: ToolBridge,
  responseFormat: ResponseFormat | undefined,
): string[] {
  const sections = renderPreambleSections(bridge, responseFormat);
  const messages = [...pending];
  const current = messages.pop();
  if (messages.length > 0) sections.push(renderTranscript(messages));
  if (current && (current.role === "assistant" || current.role === "tool")) {
    // A trailing assistant or tool turn is replayed as history by `buildPrompt`.
    sections.push(renderTranscript([current]));
    sections.push(CONTINUATION_PROMPT);
  }
  return sections;
}

/** Instruction appended when the request ends on an assistant or tool turn. */
const CONTINUATION_PROMPT = "Produce the next assistant message.";

/**
 * The prompt sections that do not carry conversation text, in prompt order.
 *
 * `count_tokens` charges the conversation from the normalised messages, so
 * counting the replayed transcript as well scanned every message twice for no
 * extra signal (measured: two thirds of `count_tokens` CPU on a long body, and a
 * multi-turn request counted its own history twice). The sections returned here
 * are the ones the message list cannot represent: the bridge, the response
 * format and, for a trailing assistant/tool turn, the continuation instruction.
 */
export function renderPromptPreamble(
  pending: InternalMessage[],
  bridge: ToolBridge,
  responseFormat: ResponseFormat | undefined,
): string[] {
  const sections = renderPreambleSections(bridge, responseFormat);
  const current = pending[pending.length - 1];
  if (current && (current.role === "assistant" || current.role === "tool")) sections.push(CONTINUATION_PROMPT);
  return sections;
}

/**
 * Estimate the prompt size of a normalised request.
 *
 * The count endpoints must describe the prompt the gateway will really send,
 * not a second approximation of the messages. This uses the same bridge,
 * response-format section and transcript renderer as `buildPrompt()`, so a
 * change to the prompt composition cannot leave either counter behind.
 *
 * Attachments are not part of this text estimate: the count endpoints charge
 * media separately and do not download bytes. A media-only request still
 * contributes its placeholder text through the normalised message body.
 */
export function estimatePromptTokens(request: InternalRequest): number {
  const parts: string[] = [];
  for (const message of request.messages) {
    const fragments: string[] = [];
    if (message.text.length > 0) fragments.push(message.text);
    for (const call of message.toolCalls ?? []) {
      fragments.push(`${call.name} ${call.arguments}`);
    }
    parts.push(fragments.join("\n"));
  }
  const conversationTokens = estimateConversationTokens(parts);
  const bridge = createToolBridge(request.tools, request.toolChoice, {
    parallelToolCalls: request.parallelToolCalls,
  });
  const overheadTokens = bridge.active ? request.tools.length * 4 : 0;
  const preambleTokens = renderPromptPreamble(request.messages, bridge, request.responseFormat).reduce(
    (total, section) => total + estimateTokens(section),
    0,
  );
  return Math.max(1, conversationTokens + overheadTokens + preambleTokens);
}

function renderPreambleSections(bridge: ToolBridge, responseFormat: ResponseFormat | undefined): string[] {
  const sections: string[] = [];
  if (bridge.active) sections.push(bridge.instructions);
  const formatSection = renderResponseFormat(responseFormat);
  if (formatSection) sections.push(formatSection);
  return sections;
}

/**
 * Render the caller's JSON output request into a prompt section.
 *
 * OpenCode has no per-request output-schema control, so — exactly like the tool
 * bridge — the contract is carried by the prompt and depends on the model
 * following it.
 */
function renderResponseFormat(format: ResponseFormat | undefined): string {
  if (!format) return "";
  const lines = [
    "# Response format",
    "",
    "Reply with a single valid JSON value and nothing else: no prose before or after it,",
    "no Markdown code fence and no commentary. The calling application parses the whole",
    "reply as JSON.",
  ];
  if (format.type === "json_schema") {
    lines.push("", "The value must validate against this JSON Schema:");
    lines.push("", format.name ? `Schema name: ${format.name}` : "Schema name: (unnamed)");
    lines.push("", JSON.stringify(format.schema ?? { type: "object" }, null, 2));
  }
  return lines.join("\n");
}

/**
 * Collect the attachments to send upstream.
 *
 * Enforces both the per-request file count and the **combined** byte budget:
 * an attachment that does not fit is dropped entirely (never truncated) and its
 * name is reported back so the prompt can record the omission.
 */
function collectAttachments(
  messages: InternalMessage[],
  config: Config,
): { files: OpencodePromptFileAttachment[]; omitted: string[] } {
  const files: OpencodePromptFileAttachment[] = [];
  const omitted: string[] = [];
  let totalBytes = 0;

  for (const message of messages) {
    if (message.role !== "user") continue;
    for (const attachment of message.attachments ?? []) {
      const name = attachment.name ?? attachment.mime;
      if (files.length + omitted.length >= config.maxAttachments) {
        omitted.push(`${name} (over the ${config.maxAttachments}-file limit)`);
        continue;
      }
      const size = attachment.size ?? Math.floor((attachment.data.length * 3) / 4);
      if (totalBytes + size > config.maxAttachmentBytes) {
        omitted.push(name);
        continue;
      }
      totalBytes += size;
      files.push(toPromptAttachment(attachment));
    }
  }

  return { files, omitted };
}

/** Convert a resolved attachment into the OpenCode prompt attachment shape. */
function toPromptAttachment(attachment: Attachment): OpencodePromptFileAttachment {
  return {
    uri: buildDataUri(attachment),
    source: { type: "inline" },
    ...(attachment.name ? { name: attachment.name } : {}),
  };
}

function validateAttachments(request: InternalRequest, info: OpencodeModelInfo | undefined, models: ModelRegistry): void {
  if (!info) return;
  for (const message of request.messages) {
    for (const attachment of message.attachments ?? []) {
      const modality = modalityFor(attachment.kind);
      if (modality === undefined) continue;
      if (!models.supportsInput(info, modality)) {
        throw ApiError.badRequest(
          `Model '${info.modelID}' does not accept ${modality} input (supported: ${info.capabilities.input.join(", ")}).`,
          { code: "unsupported_modality", param: "messages" },
        );
      }
    }
  }
}

function modalityFor(kind: Attachment["kind"]): string | undefined {
  switch (kind) {
    case "image":
      return "image";
    case "audio":
      return "audio";
    case "video":
      return "video";
    case "text":
      return "text";
    case "document":
    case "binary":
    default:
      // `capabilities.input` only ever lists text, image, audio and video
      // (`docs/ARCHITECTURE.md` §2), so there is no value a `document` could be
      // compared against. Mapping it to `"pdf"` made every PDF fail with
      // `400 unsupported_modality` before a session existed, although the
      // `document` block is documented as supported. The attachment is forwarded
      // and a provider that cannot read it answers for itself.
      return undefined;
  }
}

/**
 * Built-in OpenCode tool actions denied for sessions whose tools are bridged
 * through the prompt. Without this the model reaches for its own shell or web
 * tools instead of emitting a bridged tool call.
 *
 * Exported so the bridge prompt and the enforcement can be asserted against the
 * same list.
 */
export const BRIDGE_DENIED_ACTIONS = ["bash", "webfetch", "websearch", "edit", "write", "patch", "task", "skill"] as const;

/**
 * Permission profile of the upstream session a request needs.
 *
 * A session is created with, or without, the bridge deny rules; that decision is
 * part of its identity, so a session created under one profile is never handed
 * to a request that needs the other. Derived from the effective decision rather
 * than from `config.toolBridgeDenyNativeTools` alone: a request that declares no
 * tools runs unrestricted even when the deny list is enabled.
 */
function permissionProfileFor(config: Config, denyNativeTools: boolean): string {
  return denyNativeTools && config.toolBridgeDenyNativeTools ? "deny-native-tools" : "default";
}

function permissionsFor(
  config: Config,
  denyNativeTools: boolean,
): { action: string; resource: string; effect: string }[] | undefined {
  const rules: { action: string; resource: string; effect: string }[] = [...(config.agentPermissions ?? [])];
  if (denyNativeTools && config.toolBridgeDenyNativeTools) {
    for (const action of BRIDGE_DENIED_ACTIONS) {
      rules.push({ action, resource: "*", effect: "deny" });
    }
  }
  return rules.length > 0 ? rules : undefined;
}

function deriveTitle(messages: InternalMessage[]): string {
  const firstUser = messages.find((message) => message.role === "user");
  const source = firstUser?.text ?? "opencode-api request";
  const single = source.replace(/\s+/g, " ").trim();
  return single.length > 60 ? `${single.slice(0, 57)}...` : single || "opencode-api request";
}

function mapFinish(finish: OpencodeFinish | undefined): FinishReason {
  switch (finish) {
    case "length":
      return "length";
    case "tool-calls":
      return "tool_calls";
    case "content-filter":
      return "content_filter";
    case "error":
      return "error";
    case "unknown":
    case "stop":
    case undefined:
      return "stop";
    default:
      return "stop";
  }
}

function structuredError(value: unknown): ApiError {
  const record = (typeof value === "object" && value !== null ? value : {}) as OpencodeStructuredError;
  // One classifier for both transports. The event path used to map every 4xx
  // other than 404/429 to a caller-fault 400 (an upstream 401 became the
  // caller's fault) and every 5xx to 503 (the HTTP path answers 502), and it
  // never checked `provider.unavailable`, so the same provider condition
  // produced a different status — and a different metric label — depending on
  // whether it arrived in a response or an event.
  // Event payloads come from the same untrusted JSON boundary as HTTP error
  // bodies: only strings and finite numbers may reach `fromUpstreamError()`.
  const type = typeof record.type === "string" && record.type.length > 0 ? record.type : undefined;
  const status =
    typeof record.status === "number" && Number.isFinite(record.status) ? record.status : undefined;
  const retryAfterMs =
    typeof record.retryAfterMs === "number" && Number.isFinite(record.retryAfterMs) && record.retryAfterMs > 0
      ? record.retryAfterMs
      : undefined;
  return fromUpstreamError({
    ...(type === undefined ? {} : { type }),
    message: typeof record.message === "string" ? record.message : "OpenCode reported a failure.",
    ...(status === undefined ? {} : { status }),
    ...(retryAfterMs === undefined ? {} : { retryAfterMs }),
  });
}

function structuredErrorMessage(value: unknown): string {
  return structuredError(value).message;
}

function isStaleSession(error: ApiError): boolean {
  // `fromUpstreamError()` preserves `upstreamStatus` next to the caller-facing
  // status, so either field can carry the 404 of a session that no longer
  // exists; classifying on only one of them made this guard unreachable.
  return error.status === 404 || error.upstreamStatus === 404;
}

async function safeInterrupt(client: OpencodeClient, sessionId: string, log: Logger): Promise<void> {
  try {
    await client.interrupt(sessionId);
  } catch (error) {
    log.debug({ err: error instanceof Error ? error.message : String(error) }, "could not interrupt upstream session");
  }
}

/** Bound a best-effort promise even when the callee ignores its timeout hint. */
async function withBoundedTimeout<T>(promise: Promise<T>, timeoutMs: number, label: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_resolve, reject) => {
        timer = setTimeout(() => reject(new Error(`${label} timed out after ${timeoutMs} ms`)), timeoutMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

/** Preserve an operator-cancellation reason; otherwise report a caller abort. */
function abortError(signal: AbortSignal | undefined): ApiError {
  const reason = signal?.reason;
  if (reason instanceof ApiError && reason.code === "request_cancelled") return reason;
  return new ApiError(499, "timeout_error", "Client disconnected.");
}

/**
 * The part of a step-scoped consolidated snapshot the delta channel has not seen.
 *
 * `session.text.ended` / `session.reasoning.ended` describe one step, so their
 * `text` field must be reconciled against what *that step* already delivered —
 * not against the whole turn. An empty `seen` means the step produced no deltas
 * and the snapshot is its entire contribution; a snapshot that does not extend
 * what was delivered is ignored rather than trusted, because replacing the answer
 * with it would corrupt a turn whose deltas came from a different step.
 */
function unseenStepText(snapshot: string, seen: string): string {
  if (snapshot.length <= seen.length) return "";
  if (seen.length === 0) return snapshot;
  return snapshot.startsWith(seen) ? snapshot.slice(seen.length) : "";
}

function stringValue(value: unknown): string {
  return typeof value === "string" ? value : "";
}

/** Buffered bridge between the shared event hub and a single completion. */
class EventQueue {
  #items: OpencodeEvent[] = [];
  /**
   * Read cursor into `#items`. Dequeuing used to call `Array.prototype.shift()`,
   * which moves every remaining element, so draining a backlog that grew during a
   * backpressure stall cost O(n²) exactly when the process was already under
   * pressure. The array is released once it is fully consumed, which keeps the
   * retention bounded.
   */
  #head = 0;
  #overflowed = false;
  readonly #waiters: Array<(value: OpencodeEvent) => void> = [];
  /** Backlog bound; `OPENCODE_QUEUE_MAX_EVENTS`, defaulting to the old constant. */
  readonly #limit: number;

  constructor(limit: number = MAX_QUEUED_EVENTS) {
    this.#limit = Math.max(1, limit);
  }

  /** True once a frame was rejected because the queue hit its bound. */
  get overflowed(): boolean {
    return this.#overflowed;
  }

  /** Frames waiting for the consumer. A terminal frame already here must win. */
  get pending(): number {
    return this.#items.length - this.#head;
  }

  push(event: OpencodeEvent): void {
    const waiter = this.#waiters.shift();
    if (waiter) waiter(event);
    else if (this.#items.length - this.#head >= this.#limit) this.#overflowed = true;
    else this.#items.push(event);
  }

  async next(timeoutMs: number, signal?: AbortSignal): Promise<OpencodeEvent | "timeout" | "aborted"> {
    // The abort wins over any buffered frame. Draining the backlog first let a
    // disconnected caller keep billing up to `MAX_QUEUED_EVENTS` frames, then
    // recorded the turn as a success and committed its session.
    if (signal?.aborted) return "aborted";
    if (this.#head < this.#items.length) {
      const event = this.#items[this.#head] as OpencodeEvent;
      this.#head += 1;
      if (this.#head === this.#items.length) {
        this.#items = [];
        this.#head = 0;
      }
      return event;
    }

    return await new Promise<OpencodeEvent | "timeout" | "aborted">((resolve) => {
      let settled = false;
      const finish = (value: OpencodeEvent | "timeout" | "aborted"): void => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        signal?.removeEventListener("abort", onAbort);
        const index = this.#waiters.indexOf(onEvent);
        if (index !== -1) this.#waiters.splice(index, 1);
        resolve(value);
      };
      const onEvent = (event: OpencodeEvent): void => finish(event);
      const onAbort = (): void => finish("aborted");
      const timer = setTimeout(() => finish("timeout"), Math.max(1, timeoutMs));
      this.#waiters.push(onEvent);
      signal?.addEventListener("abort", onAbort, { once: true });
    });
  }
}
