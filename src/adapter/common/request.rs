//! Request-shape helpers shared by the wire-format adapters.
//!
//! Port of `src/adapter/common/request.ts`.

use std::collections::HashSet;

use serde_json::Value;

/// Drop explicit `null` values for the named optional top-level fields.
///
/// SDKs commonly serialise an untouched optional option as `null`; the real
/// APIs accept that, while stricter validation rejects `null` for a plain
/// optional field. Every other key (including unknown ones) is passed through
/// untouched. A non-object body is returned unchanged.
pub fn strip_null_fields<I>(body: Value, unset_fields: I) -> Value
where
    I: IntoIterator,
    I::Item: AsRef<str>,
{
    let unset: HashSet<String> = unset_fields
        .into_iter()
        .map(|field| field.as_ref().to_string())
        .collect();
    match body {
        Value::Object(mut object) => {
            let fields: Vec<String> = object
                .iter()
                .filter(|(key, value)| value.is_null() && unset.contains(key.as_str()))
                .map(|(key, _)| key.clone())
                .collect();
            for field in fields {
                object.remove(&field);
            }
            Value::Object(object)
        }
        other => other,
    }
}
