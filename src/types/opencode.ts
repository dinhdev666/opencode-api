/**
 * Typed subset of the OpenCode 2.x HTTP API (`opencode serve`) that this
 * gateway depends on. Field names mirror `GET /openapi.json` exactly.
 */

export interface OpencodeLocationRef {
  directory: string;
}

export interface OpencodeModelRef {
  id: string;
  providerID: string;
  variant?: string;
}

export interface OpencodeModelLimit {
  context: number;
  input?: number;
  output: number;
}

export interface OpencodeModelCost {
  input?: number;
  output?: number;
  cache?: { read?: number; write?: number };
  [key: string]: unknown;
}

export interface OpencodeModelVariant {
  id: string;
  settings?: Record<string, unknown>;
  headers?: Record<string, string>;
  body?: Record<string, unknown>;
}

export interface OpencodeModelCapabilities {
  tools: boolean;
  freeform?: unknown[];
  input: string[];
  output: string[];
  temperature?: boolean;
}

export interface OpencodeModelInfo {
  id: string;
  modelID: string;
  providerID: string;
  canonical?: string;
  type?: string;
  family?: string;
  name: string;
  compatibility?: Record<string, unknown>;
  package?: string;
  settings?: Record<string, unknown>;
  headers?: Record<string, string>;
  body?: Record<string, unknown>;
  capabilities: OpencodeModelCapabilities;
  variants: OpencodeModelVariant[];
  time: { released: number };
  cost: OpencodeModelCost[];
  status: "alpha" | "beta" | "deprecated" | "active" | string;
  enabled: boolean;
  limit: OpencodeModelLimit;
}

export interface OpencodeProviderInfo {
  id: string;
  canonical?: string;
  integrationID?: string;
  name: string;
  activation: "auto" | "enabled" | "disabled" | string;
  package: string;
}

export interface OpencodeAgentInfo {
  id: string;
  name: string;
  model?: OpencodeModelRef;
  request?: { settings?: Record<string, unknown>; headers?: Record<string, string>; body?: Record<string, unknown> };
  system?: string;
  description?: string;
  mode: "subagent" | "primary" | "all" | string;
  hidden: boolean;
  steps?: number;
  permissions?: OpencodePermissionRule[];
}

export interface OpencodePermissionRule {
  action: string;
  resource: string;
  effect: "allow" | "deny" | "ask";
}

export interface OpencodeTokenUsage {
  input: number;
  output: number;
  reasoning: number;
  cache: { read: number; write: number };
}

export type OpencodeMessageOutcome = "succeeded" | "failed" | "interrupted";

export interface OpencodeSessionInfo {
  id: string;
  parentID?: string;
  projectID: string;
  agent?: string;
  model?: OpencodeModelRef;
  cost: number;
  tokens: OpencodeTokenUsage;
  outcome?: OpencodeMessageOutcome;
  time: { created: number; updated: number; busy?: number; idle?: number; viewed?: number; archived?: number };
  title?: string;
  metadata?: Record<string, unknown>;
  permissions?: OpencodePermissionRule[];
  location: OpencodeLocationRef;
}

export interface OpencodeSessionCreateRequest {
  id?: string | null;
  parentID?: string | null;
  title?: string | null;
  agent?: string | null;
  model?: OpencodeModelRef | null;
  location?: OpencodeLocationRef | null;
  metadata?: Record<string, unknown> | null;
  permissions?: OpencodePermissionRule[] | null;
}

/** Attachment as accepted by `POST /api/session/{id}/prompt`. */
export interface OpencodePromptFileAttachment {
  /** `data:<mime>;base64,<payload>` or a `file://` URI. */
  uri: string;
  source?: { type: "inline" } | { type: "uri"; uri: string };
  name?: string;
  description?: string;
}

export interface OpencodePromptRequest {
  id?: string | null;
  text: string;
  files?: OpencodePromptFileAttachment[];
  metadata?: Record<string, unknown>;
  delivery?: "steer" | "queue" | null;
  resume?: boolean | null;
}

export interface OpencodeStructuredError {
  type: string;
  message: string;
  status?: number;
  response?: { body: string };
  retryAfterMs?: number;
}

export type OpencodeFinish = "stop" | "length" | "tool-calls" | "content-filter" | "error" | "unknown";

export interface OpencodeAssistantTextPart {
  type: "text";
  text: string;
}
export interface OpencodeAssistantReasoningPart {
  type: "reasoning";
  text: string;
}
export interface OpencodeAssistantToolPart {
  type: "tool";
  id: string;
  name: string;
  executed?: boolean;
  state?: { status?: string; input?: unknown; output?: unknown; error?: unknown };
}
export type OpencodeAssistantPart =
  | OpencodeAssistantTextPart
  | OpencodeAssistantReasoningPart
  | OpencodeAssistantToolPart;

export interface OpencodeAssistantMessage {
  id: string;
  type: "assistant";
  time: { created: number; firstToken?: number; streamed?: number; completed?: number };
  agent: string;
  model: OpencodeModelRef;
  content: OpencodeAssistantPart[];
  finish?: OpencodeFinish;
  rawFinish?: string;
  cost?: number;
  tokens?: OpencodeTokenUsage;
  error?: OpencodeStructuredError;
}

export interface OpencodeUserMessage {
  id: string;
  type: "user";
  time: { created: number };
  text: string;
}

export interface OpencodeIdleMessage {
  id: string;
  type: "idle";
  time: { created: number };
  outcome?: OpencodeMessageOutcome;
  error?: OpencodeStructuredError;
}

export type OpencodeMessage = OpencodeAssistantMessage | OpencodeUserMessage | OpencodeIdleMessage;

/** Envelope for every OpenCode response body that wraps its payload in `data`. */
export interface OpencodeEnvelope<T> {
  data: T;
}

export interface OpencodeListEnvelope<T> {
  data: T[];
}

/**
 * A single frame of the `GET /api/event` server-sent event stream.
 *
 * `id` is optional because no upstream producer observed so far sets it: the
 * frame's discriminator is `type` (see `docs/ARCHITECTURE.md` §2.4) and nothing
 * in the gateway reads an envelope id.
 */
export interface OpencodeEvent<T = Record<string, unknown>> {
  id?: string;
  type: string;
  created?: number;
  location?: { directory?: string };
  data: T;
}

export interface OpencodeTextDeltaEvent {
  sessionID: string;
  assistantMessageID: string;
  ordinal: number;
  delta: string;
}

export interface OpencodeTextEndedEvent {
  sessionID: string;
  assistantMessageID: string;
  ordinal: number;
  text: string;
}

export interface OpencodeStepStartedEvent {
  sessionID: string;
  assistantMessageID: string;
  agent: string;
  model: OpencodeModelRef;
  started: number;
}

export interface OpencodeStepEndedEvent {
  sessionID: string;
  assistantMessageID: string;
  finish: OpencodeFinish;
  rawFinish?: string;
  cost?: number;
  tokens?: OpencodeTokenUsage;
}

export interface OpencodeStepFailedEvent {
  sessionID: string;
  assistantMessageID: string;
  error: OpencodeStructuredError;
  finish?: string;
  rawFinish?: string;
  tokens?: OpencodeTokenUsage;
}

export interface OpencodeToolCalledEvent {
  sessionID: string;
  assistantMessageID: string;
  id: string;
  input: unknown;
  executed: boolean;
}

export interface OpencodeToolSuccessEvent {
  sessionID: string;
  assistantMessageID: string;
  id: string;
  content?: unknown[];
  executed: boolean;
}

export interface OpencodeToolFailedEvent {
  sessionID: string;
  assistantMessageID: string;
  id: string;
  error: OpencodeStructuredError;
  executed: boolean;
}

export interface OpencodeToolInputStartedEvent {
  sessionID: string;
  assistantMessageID: string;
  id: string;
  name: string;
}

export interface OpencodeToolInputDeltaEvent {
  sessionID: string;
  assistantMessageID: string;
  id: string;
  delta: string;
}

export interface OpencodeExecutionFailedEvent {
  sessionID: string;
  assistantMessageID?: string;
  error: OpencodeStructuredError;
}
