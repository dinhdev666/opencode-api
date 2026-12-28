//! Token accounting helpers shared by every API surface.
//!
//! Port of `src/adapter/common/usage.ts`. The invariants are the ones the
//! surfaces rely on: upstream `output` excludes thinking tokens, and cache
//! buckets are reported separately from `input`, so `total_tokens` here is the
//! sum of the three upstream token classes rather than any surface's wire
//! `total_tokens`.

use serde::{Deserialize, Serialize};

pub use crate::types::EMPTY_USAGE;
use crate::types::{TokenUsage, Usage};

/// Convert upstream token accounting into the normalised shape.
///
/// `total_tokens` is `input + output + reasoning`; cache buckets stay
/// separate. Non-finite values contribute zero, matching `numberOrZero()`.
pub fn to_usage(tokens: Option<&TokenUsage>) -> Usage {
    let Some(tokens) = tokens else {
        return EMPTY_USAGE;
    };
    let input_tokens = finite_to_u64(tokens.input);
    let output_tokens = finite_to_u64(tokens.output);
    let reasoning_tokens = finite_to_u64(tokens.reasoning);
    let cache_read_tokens = tokens
        .cache
        .map(|cache| finite_to_u64(cache.read))
        .unwrap_or(0);
    let cache_write_tokens = tokens
        .cache
        .map(|cache| finite_to_u64(cache.write))
        .unwrap_or(0);
    Usage {
        input_tokens,
        output_tokens,
        reasoning_tokens,
        cache_read_tokens,
        cache_write_tokens,
        total_tokens: input_tokens + output_tokens + reasoning_tokens,
    }
}

fn finite_to_u64(value: f64) -> u64 {
    if value.is_finite() && value > 0.0 {
        value as u64
    } else {
        0
    }
}

/// Token totals in the shape OpenAI's usage objects report.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenAiTokenTotals {
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub total_tokens: u64,
}

/// Compute the shared OpenAI prompt/completion/total arithmetic once.
///
/// The prompt includes both cache buckets and the completion includes
/// reasoning, so `prompt_tokens + completion_tokens == total_tokens` on every
/// OpenAI surface. Anthropic's usage is deliberately different: its input
/// excludes cache reads and writes, so it must not use these totals.
pub fn openai_token_totals(usage: &Usage) -> OpenAiTokenTotals {
    let prompt_tokens = usage.input_tokens + usage.cache_read_tokens + usage.cache_write_tokens;
    let completion_tokens = usage.output_tokens + usage.reasoning_tokens;
    OpenAiTokenTotals {
        prompt_tokens,
        completion_tokens,
        total_tokens: prompt_tokens + completion_tokens,
    }
}

/// Sum two usage records (used to accumulate multi-step agent turns).
pub fn add_usage(left: Usage, right: Usage) -> Usage {
    Usage {
        input_tokens: left.input_tokens + right.input_tokens,
        output_tokens: left.output_tokens + right.output_tokens,
        reasoning_tokens: left.reasoning_tokens + right.reasoning_tokens,
        cache_read_tokens: left.cache_read_tokens + right.cache_read_tokens,
        cache_write_tokens: left.cache_write_tokens + right.cache_write_tokens,
        total_tokens: left.total_tokens + right.total_tokens,
    }
}

/// Characters of ordinary Latin text that fit in one token, on average.
const LATIN_CHARS_PER_TOKEN: u64 = 4;

/// One CJK ideograph, kana, Hangul syllable or CJK punctuation mark.
fn is_cjk_code_point(code_point: u32) -> bool {
    (0x1100..=0x11ff).contains(&code_point) // Hangul jamo
        || (0x3000..=0x303f).contains(&code_point) // CJK punctuation
        || (0x3040..=0x30ff).contains(&code_point) // hiragana + katakana
        || (0x3130..=0x318f).contains(&code_point) // Hangul compatibility jamo
        || (0x3400..=0x4dbf).contains(&code_point) // CJK unification extension A
        || (0x4e00..=0x9fff).contains(&code_point) // CJK unified ideographs
        || (0xac00..=0xd7af).contains(&code_point) // Hangul syllables
        || (0xf900..=0xfaff).contains(&code_point) // CJK compatibility ideographs
        || (0xff00..=0xffef).contains(&code_point) // halfwidth and fullwidth forms
        || (0x20000..=0x2ee5f).contains(&code_point) // CJK extensions B–F and I
        || (0x2f800..=0x2fa1f).contains(&code_point) // CJK compatibility supplement
        || (0x30000..=0x323af).contains(&code_point) // CJK extensions G–H
}

/// Rough token estimate used by `count_tokens`.
///
/// Every CJK character counts as one token, everything else as
/// [`LATIN_CHARS_PER_TOKEN`] characters per token, and an empty string is
/// zero. Non-empty text has a floor of one token.
pub fn estimate_tokens(text: &str) -> u64 {
    if text.is_empty() {
        return 0;
    }
    let mut tokens: u64 = 0;
    let mut latin_characters: u64 = 0;
    for character in text.chars() {
        let code_point = character as u32;
        if code_point < 0x80 {
            latin_characters += 1;
        } else if is_cjk_code_point(code_point) {
            tokens += 1;
        } else {
            // Astral non-CJK characters (emoji, mathematical symbols) count
            // once, matching the surrogate-pair handling of the TS scanner.
            latin_characters += 1;
        }
    }
    tokens += latin_characters.div_ceil(LATIN_CHARS_PER_TOKEN);
    tokens.max(1)
}

/// Estimate the prompt size of a rendered conversation.
pub fn estimate_conversation_tokens<S: AsRef<str>>(parts: &[S]) -> u64 {
    parts
        .iter()
        .map(|part| estimate_tokens(part.as_ref()) + 4)
        .sum()
}
