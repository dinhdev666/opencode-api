//! Header helpers shared by every surface adapter.
//!
//! Port of `src/adapter/common/http.ts`.

use axum::http::HeaderMap;

/// Read a non-empty, trimmed request header.
///
/// A repeated header is read from its first entry, matching Node's `string[]`
/// representation. Header names are matched case-insensitively by `HeaderMap`.
pub fn header_value(headers: &HeaderMap, name: &str) -> Option<String> {
    let raw = headers.get_all(name).iter().next()?;
    let text = raw.to_str().ok()?;
    let trimmed = trim_js_whitespace(text);
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn trim_js_whitespace(value: &str) -> &str {
    value.trim_matches(is_js_whitespace)
}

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
