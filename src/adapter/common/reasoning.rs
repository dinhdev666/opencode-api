//! Mapping between OpenAI `reasoning_effort` / Anthropic `thinking.budget_tokens`
//! and the thinking-effort variants OpenCode exposes per model.
//!
//! Port of `src/adapter/common/reasoning.ts`.
#![allow(clippy::result_large_err)]

use serde::{Deserialize, Serialize};

use crate::errors::ApiError;
use crate::types::ReasoningRequest;

pub use crate::config::ReasoningDefault as ReasoningMode;

/// Ordered thinking-effort ladder, weakest first.
pub const EFFORT_ORDER: [&str; 7] = ["none", "minimal", "low", "medium", "high", "xhigh", "max"];

/// An effort label from [`EFFORT_ORDER`].
pub type Effort = &'static str;

/// Upstream variant id that means "no explicit thinking effort".
pub const DEFAULT_VARIANT: &str = "default";

/// Decision returned by [`resolve_variant`].
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VariantDecision {
    /// Variant to send upstream, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    /// True when the request asked for thinking and the model supports it.
    pub reasoning_enabled: bool,
    /// Effort actually selected, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    /// Variant ids the model accepts (`default` included).
    pub available: Vec<String>,
    /// Human-readable explanation, surfaced through response metadata and logs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Inputs to [`resolve_variant`].
#[derive(Debug, Clone)]
pub struct ResolveVariantInput<'a, S: AsRef<str> = String> {
    pub available: &'a [S],
    pub reasoning: Option<&'a ReasoningRequest>,
    /// Variant requested explicitly through `model#variant`.
    pub explicit_variant: Option<&'a str>,
    /// Server-wide policy for reasoning output.
    pub mode: crate::config::ReasoningDefault,
}

/// Normalise the many spellings clients use for thinking effort.
pub fn normalise_effort(value: &str) -> Option<Effort> {
    if value.is_empty() {
        return None;
    }
    let mut token = String::with_capacity(value.len());
    for character in value.chars() {
        if character == '_' || character == '-' || is_js_whitespace(character) {
            continue;
        }
        for lower in character.to_lowercase() {
            token.push(lower);
        }
    }
    if token.is_empty() {
        return None;
    }
    match token.as_str() {
        "none" | "off" | "disabled" | "false" => Some("none"),
        "minimal" | "min" | "lowest" => Some("minimal"),
        "low" => Some("low"),
        "medium" | "mid" | "default" | "normal" => Some("medium"),
        "high" => Some("high"),
        "xhigh" | "extrahigh" | "veryhigh" => Some("xhigh"),
        "max" | "maximum" | "highest" => Some("max"),
        _ => None,
    }
}

fn js_trim(value: &str) -> &str {
    value.trim_matches(is_js_whitespace)
}

/// JavaScript's `String.prototype.trim()` whitespace set.
fn is_js_whitespace(character: char) -> bool {
    matches!(
        character,
        '\u{0009}'..='\u{000D}'
            | '\u{0020}'
            | '\u{00A0}'
            | '\u{1680}'
            | '\u{2000}'..='\u{200A}'
            | '\u{2028}'
            | '\u{2029}'
            | '\u{202F}'
            | '\u{205F}'
            | '\u{3000}'
            | '\u{FEFF}'
    )
}

/// Bucket an Anthropic thinking budget into an effort label.
pub fn effort_from_budget(budget_tokens: f64) -> Effort {
    if !budget_tokens.is_finite() || budget_tokens <= 0.0 {
        return "minimal";
    }
    if budget_tokens < 2_000.0 {
        "minimal"
    } else if budget_tokens < 6_000.0 {
        "low"
    } else if budget_tokens < 16_000.0 {
        "medium"
    } else if budget_tokens < 40_000.0 {
        "high"
    } else if budget_tokens < 80_000.0 {
        "xhigh"
    } else {
        "max"
    }
}

/// Bucket an effort back into a representative token budget.
pub fn budget_from_effort(effort: &str) -> u64 {
    match effort {
        "none" => 0,
        "minimal" => 1_024,
        "low" => 4_000,
        "medium" => 12_000,
        "high" => 32_000,
        "xhigh" => 64_000,
        "max" => 128_000,
        _ => 12_000,
    }
}

/// Variants that can actually satisfy a reasoning request.
fn reasoning_variants<S: AsRef<str>>(available: &[S]) -> Vec<(String, Effort)> {
    let mut ladder = Vec::new();
    for variant in available {
        let variant = variant.as_ref();
        if variant == DEFAULT_VARIANT {
            continue;
        }
        let Some(effort) = normalise_effort(variant) else {
            continue;
        };
        if effort == "none" {
            continue;
        }
        ladder.push((variant.to_string(), effort));
    }
    ladder
}

fn effort_index(effort: &str) -> isize {
    EFFORT_ORDER
        .iter()
        .position(|candidate| *candidate == effort)
        .map(|index| index as isize)
        .unwrap_or(-1)
}

/// Pick the item nearest `target` on the effort ladder.
///
/// Distances are compared by ladder position, the first item wins an exact tie
/// for the minimum, and a tie at or above the requested effort is preferred.
pub fn nearest_by_effort<'a, T, F, E>(items: &'a [T], effort_of: F, target: &str) -> Option<&'a T>
where
    F: Fn(&T) -> E,
    E: AsRef<str>,
{
    let target_index = effort_index(target);
    let mut best: Option<&'a T> = None;
    let mut best_distance = isize::MAX;
    for item in items {
        let distance = (effort_index(effort_of(item).as_ref()) - target_index).abs();
        if distance < best_distance {
            best = Some(item);
            best_distance = distance;
        }
    }
    best?;
    for item in items {
        let index = effort_index(effort_of(item).as_ref());
        if (index - target_index).abs() == best_distance && index >= target_index {
            return Some(item);
        }
    }
    best
}

/// Pick the closest variant a model actually offers.
fn nearest_variant<S: AsRef<str>>(available: &[S], effort: &str) -> Option<String> {
    let ladder = reasoning_variants(available);
    nearest_by_effort(&ladder, |entry| entry.1, effort).map(|entry| entry.0.clone())
}

/// True when the model exposes at least one real thinking-effort variant.
pub fn supports_reasoning<S: AsRef<str>>(available: &[S]) -> bool {
    !reasoning_variants(available).is_empty()
}

/// Decide which upstream variant to use and whether reasoning output should be
/// surfaced to the caller.
pub fn resolve_variant<S: AsRef<str>>(input: ResolveVariantInput<'_, S>) -> VariantDecision {
    let mut available: Vec<String> = vec![DEFAULT_VARIANT.to_string()];
    for variant in input.available {
        let variant = variant.as_ref();
        if !available.iter().any(|existing| existing == variant) {
            available.push(variant.to_string());
        }
    }
    let reasoning = input.reasoning;
    let wants_reasoning = reasoning
        .map(|reasoning| reasoning.enabled && reasoning.disabled != Some(true))
        .unwrap_or(false);

    // The kill switch outranks every other spelling, including an explicit
    // `model#variant`.
    if input.mode == crate::config::ReasoningDefault::Off {
        return VariantDecision {
            reasoning_enabled: false,
            available,
            note: Some("reasoning is disabled by server configuration".to_string()),
            ..Default::default()
        };
    }

    if let Some(explicit_variant) = input.explicit_variant {
        if !explicit_variant.is_empty() && explicit_variant != DEFAULT_VARIANT {
            if available.iter().any(|variant| variant == explicit_variant) {
                let effort = normalise_effort(explicit_variant);
                return VariantDecision {
                    variant: Some(explicit_variant.to_string()),
                    reasoning_enabled: effort.is_some_and(|effort| effort != "none")
                        && (wants_reasoning
                            || input.mode == crate::config::ReasoningDefault::Always),
                    effort: effort.map(str::to_string),
                    available,
                    note: Some(format!(
                        "variant '{}' requested through the model name",
                        explicit_variant
                    )),
                };
            }
            return VariantDecision {
                reasoning_enabled: false,
                available,
                note: Some(format!(
                    "variant '{}' is not available for this model; using the provider default",
                    explicit_variant
                )),
                ..Default::default()
            };
        }
    }

    if !wants_reasoning && input.mode != crate::config::ReasoningDefault::Always {
        return VariantDecision {
            reasoning_enabled: false,
            available,
            note: Some("no thinking effort requested".to_string()),
            ..Default::default()
        };
    }

    if !supports_reasoning(&available) {
        return VariantDecision {
            reasoning_enabled: false,
            available,
            note: Some("the selected model does not expose thinking-effort variants".to_string()),
            ..Default::default()
        };
    }

    let effort: Effort = if let Some(reasoning) = reasoning {
        if reasoning.budget_tokens.is_some() && reasoning.effort.is_none() {
            effort_from_budget(reasoning.budget_tokens.unwrap_or(0) as f64)
        } else if let Some(effort) = reasoning.effort.as_deref() {
            normalise_effort(effort).unwrap_or("medium")
        } else {
            "medium"
        }
    } else {
        "medium"
    };

    if effort == "none" {
        return VariantDecision {
            reasoning_enabled: false,
            available,
            note: Some("thinking effort resolved to 'none'".to_string()),
            ..Default::default()
        };
    }

    let Some(variant) = nearest_variant(&available, effort) else {
        return VariantDecision {
            reasoning_enabled: false,
            available,
            note: Some("no matching thinking-effort variant".to_string()),
            ..Default::default()
        };
    };

    let note = if variant == effort {
        None
    } else {
        Some(format!(
            "thinking effort '{}' mapped to variant '{}'",
            effort, variant
        ))
    };
    VariantDecision {
        variant: Some(variant),
        reasoning_enabled: true,
        effort: Some(effort.to_string()),
        available,
        note,
    }
}

/// Build a normalised reasoning request from an OpenAI `reasoning_effort` value.
///
/// A non-empty value `normalise_effort()` does not know is rejected with
/// `400 invalid_request` naming `param`. An empty or absent value means
/// "unset".
pub fn reasoning_from_effort(
    effort: Option<&str>,
    param: &str,
) -> Result<Option<ReasoningRequest>, ApiError> {
    let Some(effort) = effort else {
        return Ok(None);
    };
    if js_trim(effort).is_empty() {
        return Ok(None);
    }
    let Some(normalised) = normalise_effort(effort) else {
        return Err(ApiError::bad_request(format!(
            "`{}` must be one of {} (received `{}`).",
            param,
            EFFORT_ORDER.join(", "),
            effort
        ))
        .with_code("invalid_request")
        .with_param(param));
    };
    if normalised == "none" {
        return Ok(Some(ReasoningRequest {
            enabled: false,
            effort: Some("none".to_string()),
            budget_tokens: None,
            disabled: Some(true),
        }));
    }
    Ok(Some(ReasoningRequest {
        enabled: true,
        effort: Some(normalised.to_string()),
        budget_tokens: None,
        disabled: None,
    }))
}

/// Convenience wrapper for the default `reasoning_effort` parameter name.
pub fn reasoning_from_effort_default(
    effort: Option<&str>,
) -> Result<Option<ReasoningRequest>, ApiError> {
    reasoning_from_effort(effort, "reasoning_effort")
}

/// Anthropic `thinking` object fields consumed by [`reasoning_from_thinking`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ThinkingInput<'a> {
    pub r#type: Option<&'a str>,
    pub budget_tokens: Option<u64>,
    pub effort: Option<&'a str>,
}

/// Build a normalised reasoning request from an Anthropic `thinking` object.
pub fn reasoning_from_thinking(
    thinking: Option<ThinkingInput<'_>>,
) -> Result<Option<ReasoningRequest>, ApiError> {
    let Some(thinking) = thinking else {
        return Ok(None);
    };
    let kind = thinking.r#type.map(str::to_lowercase);
    if kind.as_deref() == Some("disabled") {
        return Ok(Some(ReasoningRequest {
            enabled: false,
            effort: None,
            budget_tokens: None,
            disabled: Some(true),
        }));
    }
    if let Some(budget_tokens) = thinking.budget_tokens {
        return Ok(Some(ReasoningRequest {
            enabled: true,
            effort: None,
            budget_tokens: Some(budget_tokens),
            disabled: None,
        }));
    }
    if let Some(effort) = thinking.effort {
        if !js_trim(effort).is_empty() {
            return reasoning_from_effort(Some(effort), "thinking.effort");
        }
    }
    if matches!(kind.as_deref(), Some("enabled" | "adaptive")) {
        return Ok(Some(ReasoningRequest {
            enabled: true,
            effort: Some("medium".to_string()),
            budget_tokens: None,
            disabled: None,
        }));
    }
    Ok(None)
}
