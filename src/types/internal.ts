/**
 * Internal, wire-format-agnostic representation of a chat/completion request.
 *
 * Every public API surface (OpenAI chat completions, OpenAI legacy completions,
 * OpenAI responses, Anthropic messages) is normalised into these types before it
 * reaches the OpenCode upstream layer. Adapters only translate between their own
 * wire format and this model.
 */

/** Which public API surface produced a request. Used to shape the response. */
export type Surface = "openai.chat" | "openai.completions" | "openai.responses" | "anthropic.messages";

export type MessageRole = "system" | "developer" | "user" | "assistant" | "tool";

/** Broad media category, derived from the MIME type. */
export type AttachmentKind = "image" | "audio" | "video" | "document" | "text" | "binary";

/** A fully resolved, in-memory attachment ready to be sent upstream. */
export interface Attachment {
  /** Base64 payload without a `data:` prefix. */
  data: string;
  /** Normalised MIME type, e.g. `image/png`. */
  mime: string;
  /** Broad category derived from `mime`. */
  kind: AttachmentKind;
  /** Original file name, when known. */
  name?: string;
  /** Where the bytes came from; used for logging and error messages. */
  origin?: string;
  /** Size of the decoded payload in bytes. */
  size?: number;
}

/** A client-supplied tool declaration (OpenAI `tools` / Anthropic `tools`). */
export interface ToolDefinition {
  name: string;
  description?: string;
  /** JSON Schema object describing the tool arguments. */
  parameters: Record<string, unknown>;
}

/** A tool invocation emitted by the model. */
export interface ToolCall {
  id: string;
  name: string;
  /** Raw JSON string of the arguments, as required by both wire formats. */
  arguments: string;
}

/** One normalised conversation turn. */
export interface InternalMessage {
  role: MessageRole;
  /** Flattened textual content of the turn. */
  text: string;
  /** Attachments carried by this turn (user turns only, in practice). */
  attachments?: Attachment[];
  /** Assistant tool invocations. */
  toolCalls?: ToolCall[];
  /** For `role: "tool"`: the id of the tool call this message answers. */
  toolCallId?: string;
  /** For `role: "tool"`: the tool name. */
  name?: string;
}

/** Normalised reasoning request. */
export interface ReasoningRequest {
  /** True when the caller explicitly asked for reasoning output. */
  enabled: boolean;
  /** Requested effort label, as supplied by the caller (already lower-cased). */
  effort?: string;
  /** Anthropic `thinking.budget_tokens`, when supplied. */
  budgetTokens?: number;
  /** True when the caller explicitly disabled reasoning (Anthropic `thinking.type=disabled`). */
  disabled?: boolean;
}

/**
 * JSON output shape requested by the caller.
 *
 * OpenAI chat sends `response_format`, the Responses surface sends
 * `text.format`. OpenCode cannot receive an output schema, so the gateway
 * renders it into the prompt (see `buildPrompt`); it is a best-effort contract
 * with the model, not a server-enforced one.
 */
export interface ResponseFormat {
  type: "json_object" | "json_schema";
  /** Schema name, when the caller supplied one. */
  name?: string;
  /** JSON Schema the reply should validate against. */
  schema?: Record<string, unknown>;
}

/** A fully normalised completion request. */
export interface InternalRequest {
  surface: Surface;
  /** Canonical upstream model reference, e.g. `opencode/deepseek-v4.1-flash-free`. */
  model: string;
  /** Explicit thinking-effort variant requested through `model#variant`. */
  variant?: string;
  messages: InternalMessage[];
  stream: boolean;
  /** Client tools to bridge into the prompt. Empty when the caller sent none. */
  tools: ToolDefinition[];
  toolChoice?: "auto" | "none" | "required" | { name: string };
  /**
   * When `false`, the bridged tool instructions ask the model for at most one
   * tool call per turn. Unset and `true` both mean "as many as it needs".
   */
  parallelToolCalls?: boolean;
  reasoning?: ReasoningRequest;
  /** Requested JSON output shape; rendered into the prompt. */
  responseFormat?: ResponseFormat;
  temperature?: number;
  topP?: number;
  maxTokens?: number;
  /**
   * OpenAI `service_tier` (`"auto"` / `"default"` / `"flex"` / …).
   *
   * Recorded so the OpenAI surfaces can report it through
   * `x_opencode.unapplied`: the OpenCode agent loop selects the upstream tier,
   * so the gateway cannot honour the caller's choice.
   */
  serviceTier?: string;
  stop?: string[];
  /** Explicit conversation key (`x-conversation-id` header). */
  conversationKey?: string;
  /** OpenCode agent to run the turn with; defaults to the server configuration. */
  agent?: string;
  /**
   * Extra client-side correlation data carried on the internal request for
   * future use. It is never logged and never forwarded to the upstream model
   * provider; the surfaces that accept it document it as accepted-and-ignored.
   */
  metadata?: Record<string, unknown>;
}

/** Token accounting normalised across wire formats. */
export interface Usage {
  inputTokens: number;
  outputTokens: number;
  reasoningTokens: number;
  cacheReadTokens: number;
  cacheWriteTokens: number;
  totalTokens: number;
}

export const EMPTY_USAGE: Usage = Object.freeze({
  inputTokens: 0,
  outputTokens: 0,
  reasoningTokens: 0,
  cacheReadTokens: 0,
  cacheWriteTokens: 0,
  totalTokens: 0,
});

export type FinishReason = "stop" | "length" | "tool_calls" | "content_filter" | "error" | "cancelled";

/** A native OpenCode tool invocation observed in the upstream event stream. */
export interface NativeToolActivity {
  id: string;
  name: string;
  status: "started" | "input" | "called" | "succeeded" | "failed";
  input?: unknown;
  error?: string;
}

/**
 * Normalised stream of completion events. Adapters translate this into their
 * own SSE framing (or reduce it to a single JSON body for non-streaming calls).
 */
export type CompletionEvent =
  | {
      kind: "start";
      sessionId: string;
      messageId: string;
      model: string;
      variant?: string;
      agent?: string;
      reusedSession: boolean;
      /** True when thinking-effort output will be surfaced. */
      reasoningEnabled: boolean;
      /** Explanation of the variant/reasoning decision, for diagnostics. */
      note?: string;
      /** Model the caller requested when a fallback answered instead. */
      fallbackFrom?: string;
      /** Total model attempts made for this turn (primary included). */
      fallbackAttempts?: number;
    }
  | { kind: "reasoning_delta"; text: string; ordinal: number }
  | {
      kind: "reasoning_end";
      text: string;
      ordinal: number;
      /** Upstream assistant message id, when known. */
      messageId?: string;
    }
  | { kind: "text_delta"; text: string; ordinal: number }
  | {
      kind: "text_end";
      text: string;
      ordinal: number;
      /** Upstream assistant message id, when known. */
      messageId?: string;
    }
  | { kind: "tool_calls"; calls: ToolCall[] }
  | { kind: "native_tool"; activity: NativeToolActivity }
  | { kind: "usage"; usage: Usage }
  | {
      kind: "end";
      finishReason: FinishReason;
      usage: Usage;
      messageId: string;
      rawFinish?: string;
      /**
       * Provider-reported cost of the turn, when the upstream reported one.
       *
       * Summed across the steps of one turn; absent when every step omitted it
       * or reported zero, so a surface can add `x_opencode.cost` only when the
       * number is real instead of publishing a misleading `0`.
       */
      cost?: number;
    }
  | {
      kind: "error";
      error: import("../errors.js").ApiError;
      /** Usage accumulated before a failed/cancelled turn ended. */
      usage?: Usage;
      /** Provider-reported spend accumulated before the failure, when positive. */
      cost?: number;
    };
