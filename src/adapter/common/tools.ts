/**
 * Tool bridging.
 *
 * OpenCode's agent loop owns its own tool set; it cannot accept tool schemas
 * from an individual HTTP caller. To offer function calling to OpenAI and
 * Anthropic clients the gateway therefore renders the caller's tool
 * declarations into the prompt and asks the model to answer with a sentinel
 * delimited JSON envelope, which is parsed back into native `tool_calls`
 * (OpenAI) or `tool_use` blocks (Anthropic).
 *
 * Consequences, all documented in README.md:
 *   - tool calls are model-generated text, so quality depends on the model,
 *   - parallel tool calls are supported,
 *   - the assistant text around a call is preserved.
 */
import { randomUUID } from "node:crypto";
import { ApiError } from "../../errors.js";
import type { InternalMessage, ToolCall, ToolDefinition } from "../../types/internal.js";

export const TOOL_CALL_OPEN = "[[OPENCODE_TOOL_CALL]]";
export const TOOL_CALL_CLOSE = "[[/OPENCODE_TOOL_CALL]]";

export type ToolChoice = "auto" | "none" | "required" | { name: string };

export interface ToolBridgeOptions {
  /** When `false`, the prompt asks the model for at most one tool call block. */
  parallelToolCalls?: boolean;
}

export interface ToolBridge {
  /** Prompt fragment describing the available tools and the required protocol. */
  instructions: string;
  /** True when the bridge should be applied at all. */
  active: boolean;
  /** Streaming filter that separates assistant text from tool calls. */
  createFilter(): ToolCallFilter;
  /** Parse a complete assistant message. */
  parse(text: string): ParsedAssistantText;
}

export interface ParsedAssistantText {
  text: string;
  calls: ToolCall[];
}

function schemaToText(tool: ToolDefinition): string {
  const description = tool.description?.trim();
  const parameters = JSON.stringify(tool.parameters ?? { type: "object", properties: {} });
  return [
    `### ${tool.name}`,
    description ? description : "(no description provided)",
    "Arguments JSON Schema:",
    parameters,
  ].join("\n");
}

function choiceInstruction(choice: ToolChoice | undefined): string {
  if (choice === "none") {
    return "The caller disabled tool use for this turn: answer in plain text and never emit a tool call block.";
  }
  if (choice === "required") {
    return "The caller requires a tool call for this turn: emit at least one tool call block.";
  }
  if (choice && typeof choice === "object") {
    return `The caller requires the tool \`${choice.name}\` for this turn: emit exactly one tool call block for it.`;
  }
  return "Call a tool only when it is genuinely required to answer; otherwise answer directly in plain text.";
}

/**
 * Reject a `tool_choice` the request cannot satisfy.
 *
 * Silently ignoring it would run the turn with the agent's own built-in tools
 * and no bridged call, which is the opposite of what the caller asked for: a
 * choice that requires a tool call with no declared tools, or one that names a
 * function the request never declared, is a 400 like the OpenAI API returns.
 */
function assertToolChoiceHasTools(tools: ToolDefinition[], choice: ToolChoice | undefined): void {
  if (choice === undefined) return;
  if (tools.length === 0) {
    if (choice === "required" || typeof choice === "object") {
      throw ApiError.badRequest(
        "`tool_choice` requires a tool call, but the request declared no `tools`.",
        { code: "invalid_request", param: "tool_choice" },
      );
    }
    return;
  }
  if (typeof choice === "object" && !tools.some((tool) => tool.name === choice.name)) {
    throw ApiError.badRequest(`\`tool_choice\` names unknown tool '${choice.name}'.`, {
      code: "invalid_request",
      param: "tool_choice",
    });
  }
}

/**
 * Build the prompt fragment that teaches the model the tool protocol.
 * Returns an inactive bridge when there is nothing to bridge.
 */
export function createToolBridge(
  tools: ToolDefinition[],
  choice?: ToolChoice,
  options: ToolBridgeOptions = {},
): ToolBridge {
  assertToolChoiceHasTools(tools, choice);

  const active = tools.length > 0 && choice !== "none";

  const instructions = active
    ? [
        "# Tool calling",
        "",
        "HARD RULE: for this turn the only tools that exist are the ones listed under",
        "`## Available tools` below. You have no shell, no web access and no sub-agents.",
        "Never call bash, webfetch, websearch, write, edit, task or any other built-in tool.",
        "Do not explain that a tool is missing.",
        "",
        "Tool results are not available to you: the calling application executes the tool and",
        "returns the result in a later message.",
        "",
        "When you call one or more tools, reply with only tool call blocks and no other prose,",
        "using exactly this format (one block per call):",
        "",
        TOOL_CALL_OPEN,
        '{"name":"<tool name>","arguments":{ }}',
        TOOL_CALL_CLOSE,
        "",
        "`arguments` must validate against the tool's JSON Schema. Never wrap the block in a code",
        "fence, never add commentary inside the block, and never mention the block markers in prose.",
        ...(options.parallelToolCalls === false
          ? [
              "",
              "The caller does not support parallel tool calls: emit at most one tool call block per turn.",
            ]
          : []),
        "",
        "## Available tools",
        "",
        tools.map(schemaToText).join("\n\n"),
        "",
        "## Tool choice",
        "",
        choiceInstruction(choice),
      ].join("\n")
    : "";

  // The declared names are the only tool-call surface this turn has, so every
  // parser the bridge hands out rejects an envelope naming anything else.
  const declaredNames = new Set(tools.map((tool) => tool.name));

  return {
    instructions,
    active,
    createFilter: () => new ToolCallFilter(declaredNames),
    parse: (text: string) => parseAssistantText(text, declaredNames),
  };
}

/** Streaming filter that separates assistant text from tool-call envelopes. */
export class ToolCallFilter {
  /** Text that arrived but cannot be forwarded yet; see `#drain()`. */
  #pending = "";
  /** Committed envelope-body fragments; joined once when the close marker arrives. */
  #bodyParts: string[] = [];
  /** Body tail short enough to still contain a split closing marker. */
  #bodyTail = "";
  #inCall = false;
  /**
   * A parsed call just closed, so the text that follows may open with a code
   * fence the model wrapped around the block, which the reference parser drops.
   */
  #afterCall = false;
  #scanned = 0;
  readonly #calls: ToolCall[] = [];
  /**
   * Names the request declared, or `undefined` when the caller did not say.
   *
   * A call for a function the request never declared is not a tool call: OpenAI
   * and Anthropic can never return one, and forwarding it makes SDK agent loops
   * fail with "unknown function". The body is then surfaced as text instead of
   * being dropped, which is what the "unparsable body" branch already does.
   */
  readonly #allowedNames: ReadonlySet<string> | undefined;

  constructor(allowedNames?: Iterable<string>) {
    this.#allowedNames = allowedNames === undefined ? undefined : new Set(allowedNames);
  }

  /**
   * Characters examined while looking for an envelope marker.
   *
   * Every delta is searched once, plus the bounded carry from the previous one,
   * so the value stays linear in the size of the payload. It is exposed so a
   * test can pin that property (the previous implementation re-scanned the whole
   * accumulated envelope on every delta, which was quadratic).
   */
  get scannedCharacters(): number {
    return this.#scanned;
  }

  /** Feed a text delta; returns the text that may be forwarded to the caller. */
  push(delta: string): string {
    this.#pending += delta;
    return this.#drain(false);
  }

  /**
   * Flush the filter; returns any remaining text and the calls collected since
   * the previous drain.
   *
   * The calls are drained, exactly like `drainCalls()`: the previous
   * implementation returned `[...this.#calls]` without clearing them, so a
   * second `finish()` — reachable when `session.text.ended` carries an empty
   * snapshot and the turn then finalises — replayed every call the first call
   * already returned. Callers that stream emit each call once, so the shared
   * helper contract must not hand the same call out twice.
   */
  finish(): ParsedAssistantText {
    const text = this.#drain(true);
    this.#pending = "";
    this.#bodyParts = [];
    this.#bodyTail = "";
    this.#inCall = false;
    this.#afterCall = false;
    return { text, calls: this.drainCalls() };
  }

  /**
   * Advance the parser over the buffered text.
   *
   * `push()` and `finish()` both go through this single path, so the streamed
   * parser and `parseAssistantText()` — which funnels the whole message through
   * one `push()` — cannot apply different fence rules. They differ only in
   * `final`: a decision the next delta could still change is held while
   * streaming and resolved on flush.
   *
   * The previous implementation duplicated the fence handling in `push()` and
   * `finish()`: `push()` stripped the fence that precedes an envelope from
   * `before`, while `finish()` returned the held `#pending` verbatim. A fence
   * that a delta boundary left in `#pending` therefore survived the streamed
   * parse and reached the caller as a leading ` ``` ` the buffered body of the
   * same turn does not contain.
   */
  #drain(final: boolean): string {
    let output = "";

    for (;;) {
      if (this.#inCall) {
        // Only the carry plus the new text is searched: the body already
        // committed to `#bodyParts` can no longer contain the close marker.
        const combined = this.#bodyTail + this.#pending;
        this.#pending = "";
        this.#scanned += combined.length;
        const end = combined.indexOf(TOOL_CALL_CLOSE);
        if (end === -1) {
          const commit = Math.max(0, combined.length - (TOOL_CALL_CLOSE.length - 1));
          if (commit > 0) this.#bodyParts.push(combined.slice(0, commit));
          this.#bodyTail = combined.slice(commit);
          if (final) {
            // Unterminated envelope: surface it verbatim rather than dropping content.
            output += TOOL_CALL_OPEN + this.#bodyParts.join("") + this.#bodyTail;
            this.#bodyParts = [];
            this.#bodyTail = "";
            this.#inCall = false;
          }
          break;
        }
        const body = this.#bodyParts.join("") + combined.slice(0, end);
        this.#bodyParts = [];
        this.#bodyTail = "";
        this.#inCall = false;
        this.#pending = combined.slice(end + TOOL_CALL_CLOSE.length);
        const calls = parseToolCallBody(body, this.#allowedNames);
        if (calls.length > 0) {
          this.#calls.push(...calls);
          // A code fence the model wrapped around the block is dropped.
          this.#afterCall = true;
        } else {
          output += body;
        }
        continue;
      }

      if (this.#afterCall) {
        if (this.#drainAfterCall(final)) break;
        continue;
      }

      // Between envelopes: look for the next one.
      this.#scanned += this.#pending.length;
      const start = this.#pending.indexOf(TOOL_CALL_OPEN);
      if (start !== -1) {
        output += stripEnvelopeFence(this.#pending.slice(0, start));
        this.#pending = this.#pending.slice(start + TOOL_CALL_OPEN.length);
        this.#inCall = true;
        this.#bodyParts = [];
        this.#bodyTail = "";
        continue;
      }

      if (final) {
        output += this.#pending;
        this.#pending = "";
        break;
      }

      // Hold the suffix that an envelope arriving later could still change: the
      // fence the reference strips ends exactly where the marker begins, and a
      // partial marker has to survive a delta boundary. The held region stays
      // bounded (`FENCE_TAIL_LIMIT` plus the marker lookahead), so the scan above
      // stays linear in the size of the payload.
      const marker = partialMarkerLength(this.#pending);
      const fence = envelopeFenceHoldback(this.#pending.slice(0, this.#pending.length - marker));
      const hold = marker + fence;
      const emit = this.#pending.length - hold;
      if (emit > 0) {
        output += this.#pending.slice(0, emit);
        this.#pending = this.#pending.slice(emit);
      }
      break;
    }

    return output;
  }

  /**
   * Consume the leading code fence the reference parser strips after a parsed
   * call: `remainder.replace(/^\s*```[a-zA-Z0-9]*[ \t]*\r?\n?/, "")`.
   *
   * That rule needs the fence — the whitespace in front of it is only dropped
   * together with the fence — so a stream has to hold the remainder while a
   * fence could still be forming. `#afterCall` stays set until a character
   * decides it; the stripped remainder then continues as ordinary text, and a
   * remainder that turns out not to start with a fence is left untouched.
   *
   * Returns `true` when the answer depends on text that has not arrived yet.
   */
  #drainAfterCall(final: boolean): boolean {
    const text = this.#pending;
    const body = text.trimStart();
    if (body === "") {
      if (text.length > FENCE_TAIL_LIMIT) {
        // Too much whitespace for the bounded rule to still match a fence.
        this.#afterCall = false;
        return false;
      }
      // Only whitespace: it is dropped if a fence follows, kept otherwise.
      this.#afterCall = !final;
      return !final;
    }
    if (text.length - body.length > FENCE_TAIL_LIMIT) {
      // The bounded rule cannot match a fence this far in: ordinary text.
      this.#afterCall = false;
      return false;
    }
    if (!body.startsWith("`")) {
      this.#afterCall = false;
      return false;
    }

    let cut = 0;
    while (cut < FENCE.length && cut < body.length && body.charAt(cut) === "`") cut += 1;
    if (cut < FENCE.length) {
      if (cut < body.length) {
        // A non-backtick before the third backtick: this is text, not a fence.
        this.#afterCall = false;
        return false;
      }
      // One or two backticks: the third may still arrive in a later delta.
      this.#afterCall = !final;
      return !final;
    }

    // The fence starts here; the rule then eats the language tag, the horizontal
    // whitespace and one optional line break. The scan is capped like the
    // envelope rule so a pathological run cannot be buffered without bound.
    while (cut <= FENCE_TAIL_LIMIT && cut < body.length && isFenceLabel(body.charAt(cut))) cut += 1;
    while (cut <= FENCE_TAIL_LIMIT && cut < body.length && (body.charAt(cut) === " " || body.charAt(cut) === "\t")) {
      cut += 1;
    }
    if (cut > FENCE_TAIL_LIMIT) {
      // Tail longer than the bounded rule recognizes: treat it as ordinary text.
      this.#afterCall = false;
      return false;
    }
    if (cut < body.length && body.charAt(cut) === "\r") cut += 1;
    if (cut < body.length && body.charAt(cut) === "\n") cut += 1;

    // A line break ends the match for good; everything else that stopped the
    // scan is a character the reference keeps after the stripped fence.
    const decided = cut < body.length || body.charAt(cut - 1) === "\n";
    if (!decided && !final) {
      this.#afterCall = true;
      return true;
    }
    // Drop the whitespace and the fence; the remainder is ordinary text again.
    this.#pending = body.slice(cut);
    this.#afterCall = false;
    return false;
  }

  /** Return tool calls completed so far, without clearing the running total. */
  drainCalls(): ToolCall[] {
    const pending = this.#calls.splice(0, this.#calls.length);
    return pending;
  }

  get calls(): ToolCall[] {
    return this.#calls;
  }
}

/** Parse an assistant message, extracting any tool-call envelopes. */
export function parseAssistantText(text: string, allowedNames?: Iterable<string>): ParsedAssistantText {
  const filter = new ToolCallFilter(allowedNames);
  const forwarded = filter.push(text);
  const tail = filter.finish();
  return { text: forwarded + tail.text, calls: tail.calls };
}

/** Length of the ``` fence marker. */
const FENCE = "```";

/** Whitespace the old fence regexes' `\s*` matched around a fence. */
function isFenceSpace(char: string): boolean {
  return char === " " || char === "\t" || char === "\r" || char === "\n" || char === "\f" || char === "\v";
}

/** `[a-zA-Z0-9]*`, the optional language tag the old fence regexes allowed. */
function isFenceLabel(char: string): boolean {
  return (char >= "a" && char <= "z") || (char >= "A" && char <= "Z") || (char >= "0" && char <= "9");
}

/**
 * Longest code fence the envelope rule strips, backticks included.
 *
 * The fence an envelope may be wrapped in is `` ```[a-zA-Z0-9]*[ \t]*\r?\n?``,
 * whose language tag is unbounded in principle. A streamed parser has to hold a
 * trailing fence until it learns whether the next characters are an envelope, so
 * the rule is capped at a size no real language tag or padding comes near: a
 * pathological run cannot keep the hold-back buffer or the per-delta scan
 * growing. The buffered and the streamed parser share this helper, so the cap
 * cannot make them disagree.
 */
const FENCE_TAIL_LIMIT = 4096;

/**
 * Start index of the code fence stripped from the text before an envelope.
 *
 * Equivalent to `text.replace(/```[a-zA-Z0-9]*[ \t]*\r?\n?$/, "")` returning the
 * untouched text when the pattern does not match: the trailing fence is uniquely
 * determined, so parsing it backwards from the end finds it in one scan.
 */
function envelopeFenceStart(text: string): number {
  let end = text.length;
  if (end > 0 && text.charAt(end - 1) === "\n") {
    end -= 1;
    if (end > 0 && text.charAt(end - 1) === "\r") end -= 1;
  } else if (end > 0 && text.charAt(end - 1) === "\r") {
    end -= 1;
  }
  while (end > 0 && (text.charAt(end - 1) === " " || text.charAt(end - 1) === "\t")) end -= 1;
  while (end > 0 && isFenceLabel(text.charAt(end - 1))) end -= 1;
  if (end < FENCE.length || text.slice(end - FENCE.length, end) !== FENCE) return -1;
  const start = end - FENCE.length;
  return text.length - start <= FENCE_TAIL_LIMIT ? start : -1;
}

/** Drop the code fence that immediately precedes an envelope. */
function stripEnvelopeFence(text: string): string {
  const start = envelopeFenceStart(text);
  return start === -1 ? text : text.slice(0, start);
}

/**
 * Length of the suffix of `text` that a fence before an envelope could still
 * grow from.
 *
 * These characters may not be forwarded while streaming: an envelope arriving in
 * a later delta would make the reference parser strip them, and a call cannot
 * un-emit a `text_delta`. A complete fence counts as well, because whether it is
 * stripped depends on what follows it.
 */
function envelopeFenceHoldback(text: string): number {
  let end = text.length;
  if (end > 0 && text.charAt(end - 1) === "\n") {
    end -= 1;
    if (end > 0 && text.charAt(end - 1) === "\r") end -= 1;
  } else if (end > 0 && text.charAt(end - 1) === "\r") {
    end -= 1;
  }
  while (end > 0 && (text.charAt(end - 1) === " " || text.charAt(end - 1) === "\t")) end -= 1;
  while (end > 0 && isFenceLabel(text.charAt(end - 1))) end -= 1;
  if (end >= FENCE.length && text.slice(end - FENCE.length, end) === FENCE) {
    const start = end - FENCE.length;
    return Math.min(text.length - start, FENCE_TAIL_LIMIT);
  }
  // A fence whose deltas have not reached the third backtick yet: the trailing
  // backticks are held so the fence is never split across the delta boundary.
  let backticks = 0;
  while (backticks < FENCE.length && backticks < text.length && text.charAt(text.length - 1 - backticks) === "`") {
    backticks += 1;
  }
  return Math.min(backticks, FENCE_TAIL_LIMIT);
}

/** Length of the longest proper prefix of the open marker that ends `text`. */
function partialMarkerLength(text: string): number {
  const most = Math.min(TOOL_CALL_OPEN.length - 1, text.length);
  for (let length = most; length > 0; length -= 1) {
    if (text.endsWith(TOOL_CALL_OPEN.slice(0, length))) return length;
  }
  return 0;
}

/**
 * Strip one optional leading code fence, linear in the length of `text`.
 *
 * The previous `^\s*```[a-zA-Z0-9]*\s*` regex re-tried the leading `\s*` at
 * every offset, so a long whitespace run cost O(n²). This walk visits every
 * character at most once: `trimStart()` removes the leading whitespace, and the
 * optional language tag plus its trailing whitespace are consumed by one forward
 * scan.
 */
function stripOpeningFence(text: string): string {
  const trimmed = text.trimStart();
  if (!trimmed.startsWith(FENCE)) return trimmed;
  let index = FENCE.length;
  while (index < trimmed.length && isFenceLabel(trimmed.charAt(index))) index += 1;
  while (index < trimmed.length && isFenceSpace(trimmed.charAt(index))) index += 1;
  return trimmed.slice(index);
}

/**
 * Strip one optional trailing code fence, linear in the length of `text`.
 *
 * The previous `\s*```\s*$` regex re-tried the leading `\s*` at every offset: a
 * body that is a long whitespace run (model output carried across the steps of
 * a turn) cost about a second at 64 KiB. Here the trailing whitespace is
 * consumed backwards from a single starting point instead.
 */
function stripTrailingFence(text: string): string {
  let end = text.length;
  while (end > 0 && isFenceSpace(text.charAt(end - 1))) end -= 1;
  const withoutTrailingSpace = text.slice(0, end);
  if (!withoutTrailingSpace.endsWith(FENCE)) return withoutTrailingSpace;
  let after = withoutTrailingSpace.length - FENCE.length;
  while (after > 0 && isFenceSpace(withoutTrailingSpace.charAt(after - 1))) after -= 1;
  return withoutTrailingSpace.slice(0, after);
}

/**
 * Parse the JSON payload found between the envelope markers.
 *
 * When `allowedNames` is given, a call whose name is not in it is discarded, so
 * the caller can treat the whole body as unparsable and keep it as visible text.
 * The parameter is optional: without it any non-empty name is accepted.
 */
export function parseToolCallBody(body: string, allowedNames?: Iterable<string>): ToolCall[] {
  const cleaned = stripTrailingFence(stripOpeningFence(body)).trim();
  if (cleaned === "") return [];

  const allowed: ReadonlySet<string> | undefined = allowedNames === undefined ? undefined : new Set(allowedNames);
  const results: ToolCall[] = [];
  /**
   * True once a *named* call failed the declared-tool allow-list.
   *
   * An undeclared name is not merely skipped: the whole body is then treated
   * exactly like an unparsable one, so no call is produced and the text stays
   * visible to the caller (`docs/ARCHITECTURE.md` §4.4). Skipping only the entry
   * left the mirrored AI SDK tool call unresolved when a mixed envelope carried a
   * declared call next to an undeclared one, because `results.length > 0` still
   * stripped the body while the discarded entry vanished silently.
   */
  let rejectedName = false;
  const pushCall = (name: unknown, args: unknown): void => {
    if (typeof name !== "string" || name.trim() === "") return;
    const trimmed = name.trim();
    if (allowed !== undefined && !allowed.has(trimmed)) {
      rejectedName = true;
      return;
    }
    results.push({
      id: `call_${randomUUID().replace(/-/g, "").slice(0, 24)}`,
      name: trimmed,
      arguments: normaliseArguments(args),
    });
  };

  const collectParsed = (parsed: unknown): void => {
    if (Array.isArray(parsed)) {
      for (const entry of parsed) collectFromObject(entry, pushCall);
      return;
    }
    if (typeof parsed !== "object" || parsed === null) return;
    const record = parsed as Record<string, unknown>;
    const nested = record["tool_calls"] ?? record["calls"] ?? record["toolCalls"];
    if (Array.isArray(nested)) {
      for (const entry of nested) collectFromObject(entry, pushCall);
    } else if (
      typeof record["name"] === "string" ||
      typeof record["tool"] === "string" ||
      typeof record["tool_name"] === "string"
    ) {
      collectFromObject(record, pushCall);
    } else if (typeof record["function"] === "object" && record["function"] !== null) {
      collectFromObject(record, pushCall);
    } else {
      // `{"tool_name": { ...args }}` form. Reserved argument keys are rejected so
      // `{"arguments": {...}}` is treated as malformed rather than a tool name.
      const entries = Object.entries(record).filter(([key]) => !RESERVED_ARGUMENT_KEYS.has(key));
      if (entries.length === 1) {
        const [name, args] = entries[0] as [string, unknown];
        pushCall(name, args);
      }
    }
  };

  const whole = parseJsonValue(cleaned);
  if (whole) {
    collectParsed(whole.value);
    // The model may have JSON-encoded the envelope itself, so the payload parses
    // as a string instead of an object. Unwrap one level rather than leaking the
    // markers into the assistant text.
    if (results.length === 0 && typeof whole.value === "string" && whole.value.trim() !== "") {
      const inner = parseJsonValue(whole.value.trim());
      if (inner) collectParsed(inner.value);
      else for (const value of scanTopLevelJsonValues(whole.value)) collectParsed(value);
    }
    return rejectedName ? [] : results;
  }

  // The model may have emitted several adjacent top-level JSON values inside one
  // envelope (one per call). Parse each complete value instead of leaking the
  // markers into the assistant text.
  for (const value of scanTopLevelJsonValues(cleaned)) collectParsed(value);
  return rejectedName ? [] : results;
}

/** Parse one JSON value, retrying after the light trailing-comma repair. */
function parseJsonValue(text: string): { value: unknown } | undefined {
  try {
    return { value: JSON.parse(text) };
  } catch {
    // The model may have emitted a trailing comma or an unquoted key; try a
    // light repair before giving up.
    const repaired = repairTrailingCommas(text);
    try {
      return { value: JSON.parse(repaired) };
    } catch {
      return undefined;
    }
  }
}

/**
 * Drop a comma that is followed only by whitespace and a closing object or array.
 *
 * A plain `/,\s*([}\]])/g` regex also rewrites a `,}` or `,]` that the model put
 * *inside* a string value, silently corrupting the arguments. The walk below
 * skips string literals the same way `scanTopLevelJsonValues` does, so only a
 * genuine trailing comma is removed.
 */
function repairTrailingCommas(text: string): string {
  // A body with no comma at all cannot contain a trailing comma, so the walk is
  // skipped entirely. This is the common case: the repair runs on every body that
  // failed `JSON.parse`, which for a large malformed model output used to mean a
  // second full pass (measured 572 ms for a 16 MiB body).
  if (!text.includes(",")) return text;

  // Characters accumulate in an array and are joined once. `out += char` in this
  // walk measured 1.6x slower on a 16 MiB body, because each append copies the
  // growing string.
  const out: string[] = [];
  let inString = false;
  let escaped = false;

  for (let index = 0; index < text.length; index += 1) {
    const char = text.charAt(index);
    if (inString) {
      out.push(char);
      if (escaped) escaped = false;
      else if (char === "\\") escaped = true;
      else if (char === '"') inString = false;
      continue;
    }
    if (char === '"') {
      inString = true;
      out.push(char);
      continue;
    }
    if (char === ",") {
      let next = index + 1;
      // `/\s/.test(text.charAt(next))` allocated a fresh `RegExp` for every
      // skipped character, so a long whitespace run before `}` allocated one
      // object per character. `isFenceSpace` is the allocation-free predicate
      // the fence walkers already use.
      while (next < text.length && isFenceSpace(text.charAt(next))) next += 1;
      const following = text.charAt(next);
      // Only a comma directly before a closing bracket is a trailing comma.
      if (following === "}" || following === "]") continue;
    }
    out.push(char);
  }

  return out.join("");
}

/**
 * Extract every complete top-level JSON object/array from `text`.
 *
 * String literals are skipped so a brace inside a string cannot desynchronise
 * the depth counter. Values that do not parse are ignored.
 */
function scanTopLevelJsonValues(text: string): unknown[] {
  const values: unknown[] = [];
  let depth = 0;
  let start = -1;
  let inString = false;
  let escaped = false;

  for (let index = 0; index < text.length; index += 1) {
    const char = text[index];
    if (inString) {
      if (escaped) escaped = false;
      else if (char === "\\") escaped = true;
      else if (char === '"') inString = false;
      continue;
    }
    if (char === '"') {
      inString = true;
      continue;
    }
    if (char === "{" || char === "[") {
      if (depth === 0) {
        start = index;
        depth = 1;
      } else {
        depth += 1;
      }
      continue;
    }
    if (char === "}" || char === "]") {
      if (depth === 0) continue;
      depth -= 1;
      if (depth === 0 && start !== -1) {
        const parsed = parseJsonValue(text.slice(start, index + 1));
        if (parsed) values.push(parsed.value);
        start = -1;
      }
    }
  }

  return values;
}

/** Keys that describe arguments rather than name a tool in the map shorthand. */
const RESERVED_ARGUMENT_KEYS = new Set([
  "arguments",
  "args",
  "parameters",
  "input",
  "id",
  "type",
  "call_id",
  "tool_call_id",
  "tool_name",
]);

function collectFromObject(entry: unknown, pushCall: (name: unknown, args: unknown) => void): void {
  if (typeof entry !== "object" || entry === null) return;
  const record = entry as Record<string, unknown>;
  const name =
    record["name"] ??
    record["tool"] ??
    record["tool_name"] ??
    (typeof record["function"] === "object" && record["function"] !== null
      ? (record["function"] as Record<string, unknown>)["name"]
      : undefined);
  const args =
    record["arguments"] ??
    record["args"] ??
    record["parameters"] ??
    record["input"] ??
    (typeof record["function"] === "object" && record["function"] !== null
      ? (record["function"] as Record<string, unknown>)["arguments"]
      : undefined);
  pushCall(name, args ?? {});
}

/** Coerce tool arguments into the JSON string both wire formats expect. */
export function normaliseArguments(args: unknown): string {
  if (typeof args === "string") {
    const trimmed = args.trim();
    if (trimmed === "") return "{}";
    try {
      JSON.parse(trimmed);
      return trimmed;
    } catch {
      return JSON.stringify({ input: args });
    }
  }
  if (args === undefined || args === null) return "{}";
  try {
    return JSON.stringify(args);
  } catch {
    return "{}";
  }
}

/**
 * Render earlier conversation turns into a transcript that can be prepended to
 * the current prompt. OpenCode's prompt endpoint accepts a single text turn, so
 * history is replayed as text whenever a fresh upstream session is created.
 */
export function renderTranscript(messages: InternalMessage[]): string {
  if (messages.length === 0) return "";
  const blocks: string[] = [];
  /**
   * Tool call id → name, collected from the assistant turns seen so far.
   *
   * OpenAI's `role: "tool"` message and the Responses `function_call_output`
   * identify their call through `tool_call_id` / `call_id` only, and the
   * Responses adapter has no `name` to set. Without this map the model sees
   * anonymous, out-of-order results whenever calls are answered in a different
   * order than they were issued.
   */
  const nameByCallId = new Map<string, string>();
  for (const message of messages) {
    switch (message.role) {
      case "system":
      case "developer":
        blocks.push(`[system]\n${message.text}`);
        break;
      case "user": {
        const attachments = message.attachments ?? [];
        const notes = attachments
          .map((attachment) => `[attached ${attachment.kind}: ${attachment.name ?? attachment.mime}]`)
          .join("\n");
        blocks.push(`[user]\n${message.text}${notes ? `\n${notes}` : ""}`);
        break;
      }
      case "assistant": {
        for (const call of message.toolCalls ?? []) nameByCallId.set(call.id, call.name);
        const calls = (message.toolCalls ?? [])
          .map((call) => `[assistant tool call] ${call.name}(${call.arguments})`)
          .join("\n");
        const body = [message.text, calls].filter((part) => part && part.length > 0).join("\n");
        blocks.push(`[assistant]\n${body}`);
        break;
      }
      case "tool": {
        // The explicit name stays authoritative; the call map only fills the gap
        // a client leaves when it echoes the id alone.
        const answered = message.toolCallId === undefined ? undefined : nameByCallId.get(message.toolCallId);
        const name = message.name ?? answered;
        blocks.push(`[tool result${name ? ` for ${name}` : ""}]\n${message.text}`);
        break;
      }
      default:
        blocks.push(`[${String(message.role)}]\n${message.text}`);
    }
  }
  return [
    "The following is the earlier part of this conversation, provided for context.",
    "Treat it as already-said history and continue from the final message.",
    "",
    blocks.join("\n\n"),
  ].join("\n");
}

/** Render a single tool result turn. */
export function renderToolResult(message: InternalMessage): string {
  return `[tool result${message.name ? ` for ${message.name}` : ""}]\n${message.text}`;
}
