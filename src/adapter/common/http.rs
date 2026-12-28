//! Header helpers shared by every surface adapter.
//!
//! Port of `src/adapter/common/http.ts`, including Node's duplicate-header
//! joining and latin1 header-value decoding.

use axum::http::HeaderMap;

/// Read a non-empty, trimmed request header.
///
/// Node exposes duplicate headers as one joined string (`, ` between values,
/// `; ` for `cookie`) and `set-cookie` as an array whose first entry the TS
/// helper reads. Header bytes are decoded as latin1, matching Node's HTTP
/// parser, then trimmed with JavaScript whitespace semantics.
pub fn header_value(headers: &HeaderMap, name: &str) -> Option<String> {
    let values: Vec<&axum::http::HeaderValue> = headers.get_all(name).iter().collect();
    if values.is_empty() {
        return None;
    }

    if name.eq_ignore_ascii_case("set-cookie") {
        // Node exposes `set-cookie` as an array; `headerValue()` reads its
        // first entry and rejects an empty first entry without looking at the
        // rest.
        let decoded = decode_latin1(values[0].as_bytes());
        let first = trim_http_ows(&decoded);
        let trimmed = trim_js_whitespace(first);
        return if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        };
    }

    let separator = if name.eq_ignore_ascii_case("cookie") {
        "; "
    } else {
        ", "
    };
    let joined = values
        .iter()
        .map(|value| trim_http_ows(&decode_latin1(value.as_bytes())).to_string())
        .collect::<Vec<_>>()
        .join(separator);
    let trimmed = trim_js_whitespace(&joined);
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

/// Decode raw header bytes the way Node's HTTP parser does (latin1).
fn decode_latin1(bytes: &[u8]) -> String {
    bytes.iter().map(|&byte| char::from(byte)).collect()
}

/// Trim the optional whitespace an HTTP parser removes around each field value.
fn trim_http_ows(value: &str) -> &str {
    value.trim_matches(|character| character == ' ' || character == '\t')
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
