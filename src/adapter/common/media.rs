//! Media helpers shared by the surface adapters.
//!
//! Port of `src/adapter/common/media.ts`.

#![allow(clippy::result_large_err)]

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use crate::config::Config;
use crate::errors::ApiError;
use crate::media::resolve::{
    format_omission_note, resolve_attachments, HostResolver, MediaBudget, MediaBudgetLimits,
    MediaSource, OmissionReason, OmitCallback, OmittedAttachment, ResolveAttachmentsOptions,
    ResolveAttachmentsResult,
};
use crate::metrics::Metrics;
use crate::types::{Attachment, InternalMessage};
use crate::CancelToken;

/// One message whose media has been separated from its text, before resolution.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MessageMediaDraft {
    pub message: InternalMessage,
    pub sources: Vec<MediaSource>,
}

/// Options for [`resolve_message_media`].
pub struct MessageMediaOptions {
    /// Cancellation token from the inbound request.
    pub signal: Option<CancelToken>,
    /// Shared request budget.
    pub budget: MediaBudget,
    /// Request field name reported in validation errors.
    pub field: String,
    /// Called for every source the budget dropped before downloading it.
    pub on_omit: Option<OmitCallback>,
    /// Optional custom DNS resolver forwarded to the batch resolver.
    pub resolver: Option<Arc<dyn HostResolver>>,
}

impl MessageMediaOptions {
    pub fn new(budget: MediaBudget, field: impl Into<String>) -> Self {
        Self {
            signal: None,
            budget,
            field: field.into(),
            on_omit: None,
            resolver: None,
        }
    }
}

/// Accepts an explicit reason or a full omitted-attachment entry.
pub trait IntoOmissionReason {
    fn into_omission_reason(self) -> OmissionReason;
}

impl IntoOmissionReason for OmissionReason {
    fn into_omission_reason(self) -> OmissionReason {
        self
    }
}

impl IntoOmissionReason for &OmissionReason {
    fn into_omission_reason(self) -> OmissionReason {
        *self
    }
}

impl IntoOmissionReason for &OmittedAttachment {
    fn into_omission_reason(self) -> OmissionReason {
        self.reason
    }
}

impl IntoOmissionReason for OmittedAttachment {
    fn into_omission_reason(self) -> OmissionReason {
        self.reason
    }
}

/// Count a media block the request budget dropped before downloading it.
///
/// Instrumentation failure must never fail the request it observes.
pub fn record_attachment_omission<R: IntoOmissionReason>(metrics: &Metrics, omission: R) {
    let reason = omission.into_omission_reason();
    metrics
        .attachment_omissions
        .inc(&[("reason", reason.as_str())], 1.0);
}

/// URI schemes are case-insensitive, so `DATA:` is an inline payload too.
pub fn is_data_uri(value: &str) -> bool {
    value
        .as_bytes()
        .get(..5)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"data:"))
}

/// Build a media source from a URL-ish field.
///
/// An inline `data:` URI is routed to `data_uri`; everything else is a `url`.
/// `extra` fields are merged after the URI field, matching the adapter source
/// shape.
pub fn media_source_from_url(url: &str, mut extra: MediaSource) -> MediaSource {
    if is_data_uri(url) {
        if extra.data_uri.is_none() {
            extra.data_uri = Some(url.to_string());
        }
    } else if extra.url.is_none() {
        extra.url = Some(url.to_string());
    }
    extra
}

/// Render the `[kind]` / `[kind: hint]` marker used in prompt text.
pub fn media_marker(kind: &str, hint: Option<&str>) -> String {
    match hint {
        Some(hint) if !hint.is_empty() => format!("[{kind}: {hint}]"),
        _ => format!("[{kind}]"),
    }
}

/// Enforce the full-resolution rule both OpenAI media surfaces share.
pub fn assert_image_detail_auto(
    detail: Option<&str>,
    field: &str,
    param: &str,
) -> Result<(), ApiError> {
    if detail.is_none() || detail == Some("auto") {
        return Ok(());
    }
    Err(ApiError::bad_request(format!(
        "`{field}` must be \"auto\": this gateway cannot downscale media."
    ))
    .with_code("unsupported_parameter")
    .with_param(param))
}

/// Resolve the media of every message in one `resolve_attachments` call.
pub async fn resolve_message_media(
    drafts: &mut [MessageMediaDraft],
    config: &Config,
    options: MessageMediaOptions,
) -> Result<Vec<InternalMessage>, ApiError> {
    let limits = MediaBudgetLimits {
        max_count: config.max_attachments,
        max_bytes: config.max_attachment_bytes,
    };
    let mut owners: Vec<usize> = Vec::new();
    let mut all_sources: Vec<MediaSource> = Vec::new();
    let mut starts: Vec<usize> = Vec::new();
    for (index, draft) in drafts.iter().enumerate() {
        starts.push(all_sources.len());
        for source in &draft.sources {
            owners.push(index);
            all_sources.push(source.clone());
        }
    }

    let resolved = if all_sources.is_empty() {
        ResolveAttachmentsResult {
            attachments: Vec::new(),
            omitted: Vec::new(),
        }
    } else {
        resolve_attachments(
            &all_sources,
            config,
            ResolveAttachmentsOptions {
                field: Some(options.field.clone()),
                signal: options.signal.clone(),
                budget: Some(options.budget.clone()),
                resolver: options.resolver.clone(),
                concurrency: None,
                on_omit: options.on_omit.clone(),
            },
        )
        .await?
    };

    let omitted_indexes: HashSet<usize> =
        resolved.omitted.iter().map(|entry| entry.index).collect();
    let mut attachments_by_message: Vec<Vec<Attachment>> = vec![Vec::new(); drafts.len()];
    let mut attachment_index = 0usize;
    for index in 0..all_sources.len() {
        if omitted_indexes.contains(&index) {
            continue;
        }
        let Some(attachment) = resolved.attachments.get(attachment_index).cloned() else {
            break;
        };
        attachment_index += 1;
        if let Some(owner) = owners.get(index) {
            if let Some(list) = attachments_by_message.get_mut(*owner) {
                list.push(attachment);
            }
        }
    }

    let mut omitted_by_message: BTreeMap<usize, Vec<OmittedAttachment>> = BTreeMap::new();
    for omission in &resolved.omitted {
        let Some(owner) = owners.get(omission.index).copied() else {
            continue;
        };
        let start = starts.get(owner).copied().unwrap_or(0);
        let local = omission.index.saturating_sub(start);
        omitted_by_message
            .entry(owner)
            .or_default()
            .push(OmittedAttachment {
                index: local,
                name: omission.name.clone(),
                reason: omission.reason,
            });
    }

    let mut messages = Vec::with_capacity(drafts.len());
    for (index, draft) in drafts.iter_mut().enumerate() {
        let note = format_omission_note(
            omitted_by_message
                .get(&index)
                .map(Vec::as_slice)
                .unwrap_or(&[]),
            limits,
        );
        let message = &mut draft.message;
        let text = [message.text.as_str(), note.as_str()]
            .into_iter()
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join("\n");
        if !text.is_empty() {
            message.text = text;
        }
        if let Some(attachments) = attachments_by_message.get(index) {
            if !attachments.is_empty() {
                message.attachments = Some(attachments.clone());
            }
        }
        messages.push(message.clone());
    }
    Ok(messages)
}
