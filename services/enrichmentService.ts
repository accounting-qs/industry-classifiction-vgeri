
/**
 * Quantum Enrichment Service (OpenAI Edition)
 * Calls the v1/responses endpoint with the classification prompt inline.
 */

// Server only (JobProcessor); never read from browser code.
const getEnv = (key: string) => process.env[key] || undefined;

const getOpenAIKey = () => {
  const key = getEnv('OPENAI_API_KEY');
  return key ? key.trim() : undefined;
};

const INPUT_COST_PER_1M = 0.80;
const OUTPUT_COST_PER_1M = 3.20;
// 60s hard timeout on OpenAI fetch. Without it, a degraded OpenAI can hang
// sockets indefinitely and freeze the entire JobProcessor pollLoop.
const OPENAI_TIMEOUT_MS = 60000;

// The classification prompt, sent inline with every request.
// It used to live on the OpenAI dashboard as saved prompt
// pmpt_698605f8… version 2 (project "QS Contact Enrichment"). OpenAI
// retired saved prompts on 2026-12-10, and every call that referenced one
// came back "400 saved_prompts_deprecated". The text below is copied from
// that version as the request logs show it. The only change: the doubled
// quotes ""like this"" in the example are written as normal JSON quotes.
const CLASSIFY_MODEL = "gpt-4.1-mini";
const CLASSIFY_MAX_OUTPUT_TOKENS = 2048;

// OpenAI 400 error codes that mean the request itself is wrong, so every
// contact would fail the same way. Any other repeated 4xx is caught by the
// job processor's consecutive-failure breaker instead.
const OPENAI_CONFIG_ERROR_CODES = new Set([
  'saved_prompts_deprecated',
  'model_not_found',
  'invalid_api_key',
  'unsupported_parameter',
  'unknown_parameter',
  'unsupported_value',
]);
const CLASSIFY_INSTRUCTIONS = `You are a cost-efficient classification engine. Your task is to identify a company’s most granular industry classification using the minimum amount of information required. Analyze ONLY the provided HTML text. Do NOT browse, crawl, or scrape external sources. Return ONLY a raw JSON object with the following keys: classification, confidence (0–10), reasoning, input_token_usage, output_token_usage.

INSTRUCTIONS: Industry Classification must be specific and granular (e.g. “B2B SaaS for HR”, not “Software” or “Technology”). Reasoning must be one or two concise sentences explaining why the classification was chosen based on the HTML. Confidence score rules: 10 = website explicitly states the industry, 7–9 = strong inference from products or services, 0–6 = vague or insufficient information.

Error Handling: If the HTML indicates the site is inaccessible, broken, empty, or invalid, set classification to "Site Error", confidence to 0, and briefly explain the issue in reasoning.

OUTPUT RULES: Return ONLY a raw JSON object. Do NOT use markdown, code blocks, backticks, or any extra text. Output must start with { and end with }.
Respond with a valid JSON object only. For all numeric fields (confidence, usage, etc.), use digits (0-9) — never spell numbers as English words.

Example output:

{ "classification": "B2B SaaS for HR", "confidence": 10, "reasoning": "The homepage explicitly states the platform provides HR management software for businesses.", "input_token_usage": 0, "output_token_usage": 0 }
`;
const classifyUserMessage = (html: string) =>
  `Classify this company from this HTML only:\n${html}`;

console.log('🔍 OpenAI Config Check (Module Load):', {
  key: getOpenAIKey() ? 'PRESENT' : 'MISSING'
});

export interface BatchItem {
  contact_id: string;
  email: string;
  digest: string;
}

/**
 * Normalizes confidence to an integer between 1 and 10 to satisfy DB constraints.
 * Handles cases where model might return 0-1, 0-100, or strings.
 */
function normalizeConfidence(val: any): number {
  if (val === null || val === undefined) return 5;
  let num = parseFloat(val);
  if (isNaN(num)) return 5;

  // If model returns 0.0 - 1.0 (probabilities)
  if (num > 0 && num <= 1) num = num * 10;
  // If model returns 0 - 100
  else if (num > 10) num = num / 10;

  // Clamp to 1-10 range and round
  let clamped = Math.round(num);
  if (clamped < 1) clamped = 1;
  if (clamped > 10) clamped = 10;

  return clamped;
}

/**
 * Enriches a single contact using the OpenAI responses API.
 */
export async function enrichSingle(item: BatchItem): Promise<any> {
  const html_snippet = (item.digest || "").slice(0, 12000);
  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(), OPENAI_TIMEOUT_MS);
  try {
    const payload = {
      model: CLASSIFY_MODEL,
      instructions: CLASSIFY_INSTRUCTIONS,
      input: [{ role: "user", content: classifyUserMessage(html_snippet) }],
      text: { format: { type: "text" } },
      max_output_tokens: CLASSIFY_MAX_OUTPUT_TOKENS,
    };

    const response = await fetch("https://api.openai.com/v1/responses", {
      method: "POST",
      headers: {
        "Authorization": `Bearer ${getOpenAIKey()}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(payload),
      signal: controller.signal
    });

    if (!response.ok) {
      let errorBody = "";
      try {
        errorBody = await response.text();
      } catch (e) {
        errorBody = "Could not parse error body";
      }
      console.error(`❌ OpenAI API Error [${response.status}]:`, errorBody);
      const err: any = new Error(`OpenAI API Error: ${response.status} - ${errorBody.slice(0, 500)}`);
      err.http_status = response.status;
      throw err;
    }

    const data = await response.json();

    let output_text = null;
    if (data.output && Array.isArray(data.output)) {
      for (const itemOut of data.output) {
        if (itemOut.content && Array.isArray(itemOut.content)) {
          for (const content of itemOut.content) {
            if (content.type === "output_text") {
              output_text = content.text;
              break;
            }
          }
        }
        if (output_text) break;
      }
    }

    if (!output_text) {
      throw new Error("No model output returned.");
    }

    const parsed = JSON.parse(output_text);
    const usage = data.usage || {};
    const input_tokens = usage.input_tokens || 0;
    const output_tokens = usage.output_tokens || 0;

    const estimated_cost = parseFloat(
      ((input_tokens / 1_000_000 * INPUT_COST_PER_1M) +
        (output_tokens / 1_000_000 * OUTPUT_COST_PER_1M)).toFixed(6)
    );

    return {
      contact_id: item.contact_id,
      classification: parsed.classification || "Unknown",
      confidence: normalizeConfidence(parsed.confidence),
      reasoning: parsed.reasoning || "No reasoning provided.",
      input_tokens,
      output_tokens,
      cost: estimated_cost,
      status: 'completed'
    };
  } catch (err: any) {
    console.error(`Enrichment failed for ${item.contact_id}:`, err);
    const isAbort = err?.name === 'AbortError' || /aborted/i.test(err?.message || '');
    const httpStatus: number | undefined = err?.http_status;
    // A 429 with `insufficient_quota` is a hard billing state, NOT a transient
    // rate-limit — the account is out of credits. Categorize it separately so
    // the job processor can fail fast and auto-pause instead of thrashing 3
    // retries through every remaining contact (which is what happens when a
    // whole run hits a dead OpenAI account).
    const isQuota = httpStatus === 429 &&
        /insufficient_quota|exceeded your current quota|check your plan and billing/i.test(err?.message || '');
    // A request OpenAI rejects for a reason that applies to EVERY request
    // (bad key, retired feature, unknown model or parameter) is a config
    // problem, not a bad contact. Dec 2026: OpenAI retired saved prompts and
    // 35k contacts failed with the same 400 before anyone noticed. The job
    // processor pauses on this category instead of failing the queue.
    const errorCode = (err?.message || '').match(/"code":\s*"([^"]+)"/)?.[1];
    const isConfig = httpStatus === 401 || httpStatus === 403 || httpStatus === 404 ||
        (httpStatus === 400 && !!errorCode && OPENAI_CONFIG_ERROR_CODES.has(errorCode));
    let errorCategory: 'openai_quota' | 'openai_config' | 'openai_rate_limit' | 'openai_5xx' | 'openai_4xx' | 'openai_timeout' | 'parse_error' | 'unknown';
    if (isAbort) errorCategory = 'openai_timeout';
    else if (isQuota) errorCategory = 'openai_quota';
    else if (isConfig) errorCategory = 'openai_config';
    // A 429 that is NOT a dead account is OpenAI asking us to slow down.
    // The worker retries it with the transient backoff (30 s floor) rather
    // than burning the three fast retries and failing the contact — which
    // is what a plain 4xx would do, and what would happen to every item in
    // flight the moment a higher concurrency setting brushes the TPM cap.
    else if (httpStatus === 429) errorCategory = 'openai_rate_limit';
    else if (httpStatus && httpStatus >= 500) errorCategory = 'openai_5xx';
    else if (httpStatus && httpStatus >= 400) errorCategory = 'openai_4xx';
    else if (/JSON|parse|No model output/i.test(err?.message || '')) errorCategory = 'parse_error';
    else errorCategory = 'unknown';

    return {
      contact_id: item.contact_id,
      classification: "ERROR",
      confidence: 1,
      reasoning: isAbort ? `OpenAI request timed out after ${OPENAI_TIMEOUT_MS}ms` : err.message,
      input_tokens: 0,
      output_tokens: 0,
      cost: 0,
      status: 'failed',
      error_category: errorCategory,
      http_status: httpStatus
    };
  } finally {
    clearTimeout(timeoutId);
  }
}

/**
 * High-concurrency batch enrichment.
 */
export async function enrichBatch(items: BatchItem[]): Promise<any[]> {
  return await Promise.all(items.map(item => enrichSingle(item)));
}
