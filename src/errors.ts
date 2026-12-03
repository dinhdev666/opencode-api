/**
 * Error taxonomy shared by every API surface.
 *
 * `ApiError` is thrown anywhere in the gateway and rendered by the surface
 * adapters into the wire format the caller expects (OpenAI or Anthropic).
 */

export type ErrorKind =
  | "invalid_request_error"
  | "authentication_error"
  | "permission_error"
  | "not_found_error"
  | "rate_limit_error"
  | "upstream_error"
  | "timeout_error"
  | "overloaded_error"
  | "internal_error"
  | "not_implemented_error";

export interface ApiErrorOptions {
  /** Value reported in the OpenAI `code` field / Anthropic `error.type`. */
  code?: string;
  /** Parameter that caused the failure, when applicable. */
  param?: string;
  /** HTTP status forwarded from the upstream provider, when known. */
  upstreamStatus?: number;
  /** Raw upstream body, retained for logging. */
  upstreamBody?: string;
  /** Milliseconds the caller should wait before retrying. */
  retryAfterMs?: number;
  /** Underlying cause. */
  cause?: unknown;
  /** Extra detail merged into the serialised payload. */
  details?: Record<string, unknown>;
}

export class ApiError extends Error {
  readonly status: number;
  readonly kind: ErrorKind;
  readonly code: string;
  readonly param?: string;
  readonly upstreamStatus?: number;
  readonly upstreamBody?: string;
  readonly retryAfterMs?: number;
  readonly details?: Record<string, unknown>;

  constructor(status: number, kind: ErrorKind, message: string, options: ApiErrorOptions = {}) {
    super(message, options.cause === undefined ? undefined : { cause: options.cause });
    this.name = "ApiError";
    this.status = status;
    this.kind = kind;
    this.code = options.code ?? kind;
    this.param = options.param;
    this.upstreamStatus = options.upstreamStatus;
    this.upstreamBody = options.upstreamBody;
    this.retryAfterMs = options.retryAfterMs;
    this.details = options.details;
  }

  static badRequest(message: string, options: ApiErrorOptions = {}): ApiError {
    return new ApiError(400, "invalid_request_error", message, options);
  }

  static unauthorized(message = "Invalid or missing API key.", options: ApiErrorOptions = {}): ApiError {
    return new ApiError(401, "authentication_error", message, options);
  }

  static forbidden(message = "Request is not permitted.", options: ApiErrorOptions = {}): ApiError {
    return new ApiError(403, "permission_error", message, options);
  }

  static notFound(message: string, options: ApiErrorOptions = {}): ApiError {
    return new ApiError(404, "not_found_error", message, options);
  }

  static notImplemented(message: string, options: ApiErrorOptions = {}): ApiError {
    return new ApiError(501, "not_implemented_error", message, options);
  }

  static timeout(message: string, options: ApiErrorOptions = {}): ApiError {
    return new ApiError(504, "timeout_error", message, options);
  }

  static internal(message = "Internal server error.", options: ApiErrorOptions = {}): ApiError {
    return new ApiError(500, "internal_error", message, options);
  }

  static unavailable(message: string, options: ApiErrorOptions = {}): ApiError {
    return new ApiError(503, "overloaded_error", message, options);
  }

  /** True when the caller should retry the identical request later. */
  get retryable(): boolean {
    return this.status === 408 || this.status === 409 || this.status === 429 || this.status >= 500;
  }
}

/** Serialised shape used by the OpenAI-compatible error body. */
export interface OpenAiErrorBody {
  error: {
    message: string;
    type: string;
    code: string | null;
    param: string | null;
  };
}

/** Serialised shape used by the Anthropic-compatible error body. */
export interface AnthropicErrorBody {
  type: "error";
  error: {
    type: string;
    message: string;
  };
}

const OPENAI_TYPE_BY_KIND: Record<ErrorKind, string> = {
  invalid_request_error: "invalid_request_error",
  authentication_error: "invalid_request_error",
  permission_error: "invalid_request_error",
  not_found_error: "invalid_request_error",
  rate_limit_error: "rate_limit_error",
  upstream_error: "api_error",
  timeout_error: "api_error",
  overloaded_error: "api_error",
  internal_error: "api_error",
  not_implemented_error: "invalid_request_error",
};

const ANTHROPIC_TYPE_BY_KIND: Record<ErrorKind, string> = {
  invalid_request_error: "invalid_request_error",
  authentication_error: "authentication_error",
  permission_error: "permission_error",
  not_found_error: "not_found_error",
  rate_limit_error: "rate_limit_error",
  upstream_error: "api_error",
  timeout_error: "timeout_error",
  overloaded_error: "overloaded_error",
  internal_error: "api_error",
  not_implemented_error: "invalid_request_error",
};

/** Confidence that a 400 from the upstream provider is the caller's fault. */
function isCallerFault(status: number | undefined): boolean {
  return status !== undefined && status >= 400 && status < 500 && status !== 408 && status !== 429;
}

export function toOpenAiError(error: ApiError): OpenAiErrorBody {
  return {
    error: {
      message: error.message,
      type: OPENAI_TYPE_BY_KIND[error.kind] ?? "api_error",
      code: error.code ?? null,
      param: error.param ?? null,
    },
  };
}

export function toAnthropicError(error: ApiError): AnthropicErrorBody {
  return {
    type: "error",
    error: {
      type: ANTHROPIC_TYPE_BY_KIND[error.kind] ?? "api_error",
      message: error.message,
    },
  };
}

/**
 * Translate an OpenCode structured error into an `ApiError`.
 *
 * Upstream 4xx responses that describe a bad prompt are reported to the caller
 * as `invalid_request_error`; quota and availability problems keep their own
 * kind so clients can back off correctly.
 */
export function fromUpstreamError(input: {
  type?: string;
  message?: string;
  status?: number;
  response?: { body?: string };
  retryAfterMs?: number;
}): ApiError {
  const message = input.message?.trim() || "OpenCode upstream request failed.";
  const upstreamStatus = input.status;
  const upstreamBody = input.response?.body;
  const options: ApiErrorOptions = {
    code: input.type ?? "upstream_error",
    upstreamStatus,
    upstreamBody,
    retryAfterMs: input.retryAfterMs,
  };

  if (upstreamStatus === 401 || upstreamStatus === 403) {
    return new ApiError(502, "upstream_error", `OpenCode upstream rejected the request: ${message}`, options);
  }
  if (upstreamStatus === 429 || input.type === "provider.free-limit" || input.type === "provider.rate-limit") {
    return new ApiError(429, "rate_limit_error", message, { ...options, code: input.type ?? "rate_limit_error" });
  }
  if (upstreamStatus === 503 || upstreamStatus === 502 || upstreamStatus === 504) {
    return new ApiError(503, "overloaded_error", message, options);
  }
  // A vanished session is a not-found condition, not a bad request: the
  // orchestrator classifies on it to replay the conversation on a fresh session.
  // Collapsing it into the generic caller-fault branch would make that recovery
  // unreachable.
  if (upstreamStatus === 404) {
    return ApiError.notFound(message, options);
  }
  if (isCallerFault(upstreamStatus)) {
    return new ApiError(400, "invalid_request_error", message, options);
  }
  if (input.type === "provider.unavailable" || input.type === "provider.not-found") {
    return new ApiError(503, "overloaded_error", message, options);
  }
  return new ApiError(502, "upstream_error", message, options);
}

/** Normalise an arbitrary thrown value into an `ApiError`. */
export function toApiError(value: unknown, fallbackMessage = "Internal server error."): ApiError {
  if (value instanceof ApiError) return value;
  if (value instanceof Error) {
    if (value.name === "AbortError") {
      return new ApiError(499, "timeout_error", "Request was aborted.", { cause: value });
    }
    return ApiError.internal(fallbackMessage, { cause: value, details: { reason: value.message } });
  }
  return ApiError.internal(fallbackMessage, { details: { reason: String(value) } });
}
