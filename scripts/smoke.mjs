#!/usr/bin/env node
/**
 * Dependency-free smoke test for a running opencode-api gateway.
 *
 * It uses nothing but Node built-ins and global fetch, so it works against a
 * container image (via `docker compose exec`) as well as a local dev server.
 *
 * Usage:
 *   OPENCODE_API_KEY=<key> node scripts/smoke.mjs
 *   OPENCODE_API_KEY=<key> node scripts/smoke.mjs --model opencode/deepseek-v4.1-flash-free
 *   OPENCODE_API_KEY=<key> node scripts/smoke.mjs --embedding-501
 *
 * Environment:
 *   OPENCODE_API_URL   base URL of the gateway (default http://127.0.0.1:20123)
 *   OPENCODE_API_KEY   API key to send; defaults to the gateway's built-in
 *                      development key `sk-dummy-123` (a warning is printed)
 *   SMOKE_REQUEST_TIMEOUT_MS   bound on a buffered request (default 180000)
 *   SMOKE_STREAM_TIMEOUT_MS    bound on the streamed request, body included
 *                              (default 180000)
 *   SMOKE_HEALTH_TIMEOUT_MS    bound on `GET /health` (default 10000)
 *
 * Exit code: 0 when every check passes, 1 otherwise.
 */

const DEFAULT_URL = "http://127.0.0.1:20123";
const PROMPT = "Reply with exactly the word: pong";
const REQUEST_TIMEOUT_MS = Number(process.env.SMOKE_REQUEST_TIMEOUT_MS ?? 180_000);
const STREAM_TIMEOUT_MS = Number(process.env.SMOKE_STREAM_TIMEOUT_MS ?? 180_000);
const HEALTH_TIMEOUT_MS = Number(process.env.SMOKE_HEALTH_TIMEOUT_MS ?? 10_000);

const options = parseArgs(process.argv.slice(2));

const baseUrl = (process.env.OPENCODE_API_URL ?? DEFAULT_URL).replace(/\/+$/, "");
// Matches the gateway's built-in default key, so `pnpm smoke` works on a fresh
// install. Override with OPENCODE_API_KEY when you configured your own secret.
const DEFAULT_API_KEY = "sk-dummy-123";
const configuredKeys = (process.env.OPENCODE_API_KEY ?? process.env.OPENCODE_API_KEYS ?? "")
  .split(",")
  .map((value) => value.trim().replace(/^(['"`])([\s\S]*)\1$/, "$2").trim())
  .filter((value) => value.length > 0);
const apiKeys = configuredKeys.length > 0 ? [...new Set(configuredKeys)] : [DEFAULT_API_KEY];
let apiKey = apiKeys[0] ?? DEFAULT_API_KEY;

if (apiKeys.includes(DEFAULT_API_KEY)) {
  process.stderr.write(
    [
      `smoke: using the built-in default API key (${DEFAULT_API_KEY}).`,
      "       Set OPENCODE_API_KEY if the gateway was configured with another key.",
      "",
    ].join("\n"),
  );
}

/** @param {string} key */
function headersForKey(key) {
  return {
    authorization: `Bearer ${key}`,
    "x-api-key": key,
    "content-type": "application/json",
  };
}

/** @type {{name: string, ok: boolean, detail: string}[]} */
const results = [];
let model = options.model;

// Argument handling can bail out before any network call.
if (options.error) {
  process.stderr.write(`smoke: ${options.error}\n`);
  process.exit(1);
}

process.stdout.write(`opencode-api smoke test\n  url:   ${baseUrl}\n  model: ${model ?? "(from GET /v1/models)"}\n\n`);

await run("GET /health", async () => {
  const response = await request("GET", "/health", { timeoutMs: HEALTH_TIMEOUT_MS, auth: false });
  assert(response.status === 200, `expected 200, received ${response.status}`);
  const body = await json(response);
  assert(body.status === "ok", `status is ${JSON.stringify(body.status)}`);
  return `status=${body.status} upstream.ready=${body.upstream?.ready ?? "unknown"} source=${body.upstream?.source ?? "none"}`;
});

await run("GET /v1/models", async () => {
  const response = await request("GET", "/v1/models");
  assert(response.status === 200, `expected 200, received ${response.status}`);
  const body = await json(response);
  const models = Array.isArray(body.data) ? body.data : [];
  assert(models.length > 0, "the gateway returned no models");
  if (!model) {
    model = models[0].id;
    process.stdout.write(`        using model ${model}\n`);
  }
  const match = models.find((entry) => entry.id === model) ?? models[0];
  const reasoning = match.reasoning ?? {};
  const efforts = Array.isArray(reasoning.efforts) ? reasoning.efforts.join(",") : "n/a";
  return `${models.length} model(s); ${match.id} efforts=[${efforts}] reasoning.supported=${reasoning.supported ?? "n/a"}`;
});

await run("POST /v1/chat/completions (non-streaming)", async () => {
  const response = await request("POST", "/v1/chat/completions", {
    body: { model, messages: [{ role: "user", content: PROMPT }] },
  });
  if (response.status !== 200) {
    assert(false, `expected 200, received ${response.status}: ${await errorText(response)}`);
  }
  const body = await json(response);
  const choice = body.choices?.[0];
  const text = choice?.message?.content ?? "";
  assert(typeof text === "string" && text.length > 0, "the response contained no assistant text");
  assert(typeof choice?.finish_reason === "string", "the response contained no finish_reason");
  const usage = body.usage ? ` prompt=${body.usage.prompt_tokens} completion=${body.usage.completion_tokens}` : "";
  return `finish=${choice.finish_reason} chars=${text.length}${usage}`;
});

await run("POST /v1/chat/completions (streaming)", async () => {
  const response = await request("POST", "/v1/chat/completions", {
    body: { model, stream: true, messages: [{ role: "user", content: PROMPT }] },
    timeoutMs: STREAM_TIMEOUT_MS,
  });
  if (response.status !== 200) {
    assert(false, `expected 200, received ${response.status}: ${await errorText(response)}`);
  }
  const contentType = response.headers.get("content-type") ?? "";
  assert(contentType.includes("text/event-stream"), `unexpected content-type ${contentType}`);

  const { deltas, finishReason, done, error } = await readSse(response);
  if (error) assert(false, `stream reported an error: ${error}`);
  assert(deltas > 0 || finishReason !== undefined, "the stream produced no content deltas and no finish reason");
  assert(finishReason !== undefined, "the stream never reported finish_reason");
  return `${deltas} content delta(s), finish_reason=${finishReason}${done ? ", saw [DONE]" : ""}`;
});

await run("POST /v1/messages", async () => {
  assert(typeof model === "string" && model.length > 0, "no model is available: GET /v1/models did not return one");
  const bareModel = model.includes("/") ? model.slice(model.indexOf("/") + 1) : model;
  const response = await request("POST", "/v1/messages", {
    body: { model: bareModel, max_tokens: 256, messages: [{ role: "user", content: PROMPT }] },
    extraHeaders: { "anthropic-version": "2023-06-01" },
  });
  if (response.status !== 200) {
    assert(false, `expected 200, received ${response.status}: ${await errorText(response)}`);
  }
  const body = await json(response);
  const blocks = Array.isArray(body.content) ? body.content : [];
  const text = blocks
    .filter((block) => block.type === "text")
    .map((block) => block.text ?? "")
    .join("");
  assert(text.length > 0, "the response contained no text block");
  assert(typeof body.stop_reason === "string", "the response contained no stop_reason");
  return `stop_reason=${body.stop_reason} blocks=${blocks.length} chars=${text.length}`;
});

if (options.embedding501) {
  await run("POST /v1/embeddings (expects 501)", async () => {
    const response = await request("POST", "/v1/embeddings", {
      body: { model: "text-embedding-3-small", input: "hello" },
    });
    assert(response.status === 501, `expected 501, received ${response.status}`);
    const body = await json(response);
    return `501 ${body.error?.code ?? body.error?.type ?? "not_implemented_error"}`;
  });
}

process.stdout.write("\n");
for (const result of results) {
  process.stdout.write(`${result.ok ? "PASS" : "FAIL"}  ${result.name}\n      ${result.detail}\n`);
}
const failed = results.filter((result) => !result.ok).length;
process.stdout.write(`\n${results.length - failed}/${results.length} checks passed\n`);

process.exit(failed === 0 ? 0 : 1);

// ----------------------------------------------------------------- helpers ---

/**
 * Run one check, printing a readable pass/fail line as soon as it settles.
 * @param {string} name
 * @param {() => Promise<string>} fn
 */
async function run(name, fn) {
  const started = Date.now();
  try {
    const detail = await fn();
    results.push({ name, ok: true, detail: `${detail} (${Date.now() - started}ms)` });
    process.stdout.write(`PASS  ${name}\n`);
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    results.push({ name, ok: false, detail: `${message} (${Date.now() - started}ms)` });
    process.stdout.write(`FAIL  ${name}\n      ${message}\n`);
  }
}

/**
 * @param {"GET" | "POST"} method
 * @param {string} path
 * @param {{ body?: unknown, timeoutMs?: number, auth?: boolean, extraHeaders?: Record<string, string> }} [init]
 * @returns {Promise<Response>}
 */
async function request(method, path, init = {}) {
  const url = `${baseUrl}${path}`;
  const timeoutMs = init.timeoutMs ?? REQUEST_TIMEOUT_MS;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  const describe = (error) => {
    const reason = error instanceof Error ? error.message : String(error);
    const hint = /abort/i.test(reason) ? ` (timed out after ${timeoutMs}ms)` : "";
    return `request to ${method} ${url} failed: ${reason}${hint}`;
  };
  try {
    const candidates = init.auth === false ? [undefined] : [apiKey, ...apiKeys.filter((key) => key !== apiKey)];
    let response;
    for (const [index, candidate] of candidates.entries()) {
      response = await fetch(url, {
        method,
        headers: {
          ...(candidate === undefined ? {} : headersForKey(candidate)),
          ...(init.extraHeaders ?? {}),
        },
        ...(init.body === undefined ? {} : { body: JSON.stringify(init.body) }),
        signal: controller.signal,
      });
      if (response.status === 401 && index < candidates.length - 1) {
        await response.body?.cancel().catch(() => undefined);
        continue;
      }
      if (candidate !== undefined) apiKey = candidate;
      break;
    }
    if (response === undefined) {
      throw new Error("no API key candidate was attempted");
    }
    if (response.body === null) {
      clearTimeout(timer);
      return response;
    }
    // The deadline has to outlive the response head: `fetch()` resolves as soon
    // as the headers land, so clearing the timer here left a stream that stalls
    // *after* a 200 + `text/event-stream` bounded by nothing and hung the
    // script. The timer now stays armed until the body settles, which bounds
    // `readSse()` too, and a stall aborts the read with a timeout message.
    const guarded = guardBody(response.body, timer, describe);
    return new Response(guarded, {
      status: response.status,
      statusText: response.statusText,
      headers: response.headers,
    });
  } catch (error) {
    clearTimeout(timer);
    throw new Error(describe(error));
  }
}

/**
 * Re-emit `stream` while `timer` is still armed, and clear it once the body
 * settles (end of body, error, or cancellation).
 *
 * `pull()` keeps the source's backpressure: one chunk is read per pull, so this
 * does not buffer the body in memory.
 *
 * @param {ReadableStream<Uint8Array>} stream
 * @param {ReturnType<typeof setTimeout>} timer
 * @param {(error: unknown) => string} describe
 * @returns {ReadableStream<Uint8Array>}
 */
function guardBody(stream, timer, describe) {
  const reader = stream.getReader();
  return new ReadableStream({
    async pull(controller) {
      try {
        const { value, done } = await reader.read();
        if (done) {
          clearTimeout(timer);
          controller.close();
          return;
        }
        controller.enqueue(value);
      } catch (error) {
        clearTimeout(timer);
        controller.error(new Error(describe(error)));
      }
    },
    async cancel(reason) {
      clearTimeout(timer);
      try {
        await reader.cancel(reason);
      } catch {
        /* the source already errored */
      }
    },
  });
}

/** @param {Response} response */
async function json(response) {
  const text = await response.text();
  try {
    return JSON.parse(text);
  } catch {
    throw new Error(`response is not JSON: ${text.slice(0, 200)}`);
  }
}

/** @param {Response} response */
async function errorText(response) {
  try {
    const text = await response.text();
    return text.trim().slice(0, 300) || "(empty body)";
  } catch {
    return "(unreadable body)";
  }
}

/**
 * Parse an OpenAI-style SSE stream: count content deltas, capture the finish
 * reason and note whether the `[DONE]` sentinel arrived.
 * @param {Response} response
 */
async function readSse(response) {
  /** @type {ReadableStream<Uint8Array> | null} */
  const stream = response.body;
  if (!stream) throw new Error("the response has no body stream");

  const reader = stream.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  let deltas = 0;
  let finishReason;
  let done = false;
  let error;
  let bytes = 0;

  try {
    for (;;) {
      const { value, done: finished } = await reader.read();
      if (finished) break;
      bytes += value?.length ?? 0;
      if (bytes > 8 * 1024 * 1024) throw new Error("stream exceeded 8 MiB without terminating");
      buffer += decoder.decode(value, { stream: true });

      let boundary = buffer.indexOf("\n\n");
      while (boundary !== -1) {
        const frame = buffer.slice(0, boundary);
        buffer = buffer.slice(boundary + 2);
        const outcome = handleFrame(frame);
        if (outcome === "done") done = true;
        boundary = buffer.indexOf("\n\n");
      }
    }
    if (buffer.trim() !== "") handleFrame(buffer);
  } finally {
    reader.releaseLock?.();
    try {
      await stream.cancel();
    } catch {
      /* already closed */
    }
  }

  return { deltas, finishReason, done, error };

  /** @param {string} frame */
  function handleFrame(frame) {
    const dataLines = [];
    for (const line of frame.split("\n")) {
      if (line.startsWith(":")) continue; // heartbeat comment
      if (line.startsWith("event:")) continue; // named event; the JSON carries the discriminator
      if (line.startsWith("data:")) dataLines.push(line.slice(5).trimStart());
    }
    if (dataLines.length === 0) return "ignore";
    const payload = dataLines.join("\n");
    if (payload.trim() === "[DONE]") return "done";

    let parsed;
    try {
      parsed = JSON.parse(payload);
    } catch {
      return "ignore";
    }

    // Anthropic-style error frame.
    if (parsed.type === "error" && parsed.error) {
      error = parsed.error.message ?? JSON.stringify(parsed.error);
      return "error";
    }
    // OpenAI-style error frame.
    if (parsed.error) {
      error = parsed.error.message ?? JSON.stringify(parsed.error);
      return "error";
    }

    const choice = parsed.choices?.[0];
    if (choice) {
      const delta = choice.delta ?? {};
      if (typeof delta.content === "string" && delta.content.length > 0) deltas += 1;
      if (typeof delta.reasoning_content === "string" && delta.reasoning_content.length > 0) deltas += 1;
      if (Array.isArray(delta.tool_calls) && delta.tool_calls.length > 0) deltas += 1;
      if (typeof choice.finish_reason === "string" && choice.finish_reason.length > 0) {
        finishReason = choice.finish_reason;
      }
    }
    // Anthropic content_block_delta frames.
    if (parsed.type === "content_block_delta" && typeof parsed.delta?.text === "string") deltas += 1;
    if (parsed.type === "message_delta" && typeof parsed.delta?.stop_reason === "string") {
      finishReason = parsed.delta.stop_reason;
    }
    return "ok";
  }
}

/** @param {string[]} argv */
function parseArgs(argv) {
  const parsed = { model: undefined, embedding501: false, error: undefined };
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    if (arg === "--model") {
      const value = argv[index + 1];
      if (!value) {
        parsed.error = "--model requires a value, e.g. --model opencode/deepseek-v4.1-flash-free";
        return parsed;
      }
      parsed.model = value;
      index += 1;
    } else if (arg.startsWith("--model=")) {
      parsed.model = arg.slice("--model=".length);
    } else if (arg === "--embedding-501") {
      parsed.embedding501 = true;
    } else if (arg === "--help" || arg === "-h") {
      process.stdout.write(
        "Usage: node scripts/smoke.mjs [--model <id>] [--embedding-501]\n\n" +
          "  --model <id>      model to exercise (default: first entry of GET /v1/models)\n" +
          "  --embedding-501   also assert that POST /v1/embeddings returns 501\n\n" +
          "Environment: OPENCODE_API_URL (default http://127.0.0.1:20123), OPENCODE_API_KEY (default sk-dummy-123)\n",
      );
      process.exit(0);
    } else {
      parsed.error = `unknown argument '${arg}' (try --help)`;
      return parsed;
    }
  }
  return parsed;
}

/** Minimal assertion helper. @param {unknown} condition @param {string} message */
function assert(condition, message) {
  if (!condition) throw new Error(message);
}
