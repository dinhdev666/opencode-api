//! MIME helpers shared by the media resolver and the API surfaces.
//!
//! Port of `src/media/mime.ts`.

use crate::types::AttachmentKind;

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

fn trim_js_whitespace(value: &str) -> &str {
    value.trim_matches(is_js_whitespace)
}

fn mime_for_extension(extension: &str) -> Option<&'static str> {
    Some(match extension {
        ".png" => "image/png",
        ".jpg" | ".jpeg" => "image/jpeg",
        ".gif" => "image/gif",
        ".webp" => "image/webp",
        ".bmp" => "image/bmp",
        ".tif" | ".tiff" => "image/tiff",
        ".avif" => "image/avif",
        ".heic" => "image/heic",
        ".svg" => "image/svg+xml",
        ".pdf" => "application/pdf",
        ".txt" => "text/plain",
        ".md" => "text/markdown",
        ".csv" => "text/csv",
        ".json" => "application/json",
        ".xml" => "application/xml",
        ".yaml" | ".yml" => "application/yaml",
        ".html" | ".htm" => "text/html",
        ".mp3" => "audio/mpeg",
        ".wav" => "audio/wav",
        ".m4a" => "audio/mp4",
        ".aac" => "audio/aac",
        ".ogg" | ".oga" => "audio/ogg",
        ".opus" => "audio/opus",
        ".flac" => "audio/flac",
        ".weba" => "audio/webm",
        ".mp4" | ".m4v" => "video/mp4",
        ".mov" => "video/quicktime",
        ".webm" => "video/webm",
        ".mkv" => "video/x-matroska",
        ".avi" => "video/x-msvideo",
        ".mpeg" | ".mpg" => "video/mpeg",
        _ => return None,
    })
}

fn is_path_separator(character: char) -> bool {
    if cfg!(windows) {
        character == '/' || character == '\\'
    } else {
        character == '/'
    }
}

/// Node `path.extname` / `path.basename` style base name extraction.
fn base_name(file_name: &str) -> &str {
    match file_name
        .char_indices()
        .rev()
        .find(|(_, character)| is_path_separator(*character))
    {
        Some((index, character)) => &file_name[index + character.len_utf8()..],
        None => file_name,
    }
}

/// Node `path.extname` for the platform's path flavour.
fn extname(file_name: &str) -> Option<&str> {
    let base = base_name(file_name);
    if base.is_empty() {
        return None;
    }
    let last_dot = base.rfind('.')?;
    if last_dot == 0 {
        // `.hidden`, `.`, and `..` have no extension; their leading dot is part
        // of the name.
        return None;
    }
    Some(&base[last_dot..])
}

/// Look up a MIME type from a file name or extension.
///
/// Accepts a dotted extension (`.png`), a bare one (`png`) and a file name
/// (`photo.PNG`).
pub fn extension_to_mime(extension: &str) -> Option<&'static str> {
    let trimmed = trim_js_whitespace(extension);
    if trimmed.is_empty() {
        return None;
    }
    let normalised = if trimmed.starts_with('.') {
        trimmed.to_lowercase()
    } else if trimmed.contains('.') {
        extname(trimmed)?.to_lowercase()
    } else {
        format!(".{}", trimmed.to_lowercase())
    };
    mime_for_extension(&normalised)
}

/// MIME type inferred from a file name, if known.
pub fn mime_from_file_name(file_name: &str) -> Option<&'static str> {
    extension_to_mime(extname(file_name)?)
}

pub fn is_image(mime: &str) -> bool {
    normalise(mime).starts_with("image/")
}

pub fn is_audio(mime: &str) -> bool {
    let value = normalise(mime);
    value.starts_with("audio/") || value == "application/ogg"
}

pub fn is_video(mime: &str) -> bool {
    normalise(mime).starts_with("video/")
}

pub fn is_pdf(mime: &str) -> bool {
    normalise(mime) == "application/pdf"
}

pub fn is_textual(mime: &str) -> bool {
    let value = normalise(mime);
    value.starts_with("text/")
        || value == "application/json"
        || value == "application/xml"
        || value == "application/yaml"
}

/// Broad category used for capability checks and transcript rendering.
pub fn kind_from_mime(mime: &str) -> AttachmentKind {
    if is_image(mime) {
        AttachmentKind::Image
    } else if is_audio(mime) {
        AttachmentKind::Audio
    } else if is_video(mime) {
        AttachmentKind::Video
    } else if is_pdf(mime) {
        AttachmentKind::Document
    } else if is_textual(mime) {
        AttachmentKind::Text
    } else {
        AttachmentKind::Binary
    }
}

/// Strip parameters (`; charset=...`) and normalise case.
pub fn normalise(mime: &str) -> String {
    let first = mime.split(';').next().unwrap_or(mime);
    trim_js_whitespace(first).to_lowercase()
}

fn is_token_initial(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit()
}

fn is_token_rest(byte: u8) -> bool {
    is_token_initial(byte)
        || matches!(
            byte,
            b'!' | b'#' | b'$' | b'&' | b'^' | b'_' | b'.' | b'+' | b'-'
        )
}

/// True when `mime` is a parameter-free `type/subtype` value that may be
/// embedded in a `data:` URI or prompt marker.
pub fn is_valid_mime_type(mime: &str) -> bool {
    let bytes = mime.as_bytes();
    let Some(slash) = bytes.iter().position(|byte| *byte == b'/') else {
        return false;
    };
    if slash == 0 || slash + 1 >= bytes.len() {
        return false;
    }
    let (kind, subtype) = (&bytes[..slash], &bytes[slash + 1..]);
    if !kind[1..].iter().all(|byte| is_token_rest(*byte))
        || !subtype[1..].iter().all(|byte| is_token_rest(*byte))
    {
        return false;
    }
    is_token_initial(kind[0]) && is_token_initial(subtype[0])
}

/// Normalise a declared MIME value, or `None` when it would be unsafe to
/// embed.
pub fn normalise_mime_type(mime: &str) -> Option<String> {
    let value = normalise(mime);
    is_valid_mime_type(&value).then_some(value)
}

/// True when `buffer` starts with a complete, plausible GIF header.
fn is_plausible_gif(buffer: &[u8]) -> bool {
    matches!(buffer.get(..6), Some(b"GIF87a") | Some(b"GIF89a"))
}

/// True when `buffer` starts with a plausible ID3v2 tag.
fn is_plausible_id3(buffer: &[u8]) -> bool {
    if buffer.get(..3) != Some(b"ID3") {
        return false;
    }
    let major_version = buffer.get(3).copied().unwrap_or(0);
    let _revision = buffer.get(4).copied().unwrap_or(0);
    let flags = buffer.get(5).copied().unwrap_or(0);
    (2..=4).contains(&major_version) && (flags & 0xf0) == 0
}

fn read_u32_le(buffer: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes([
        buffer[offset],
        buffer[offset + 1],
        buffer[offset + 2],
        buffer[offset + 3],
    ])
}

/// True when `buffer` starts with a BMP header the image decoders would accept.
fn is_plausible_bmp(buffer: &[u8]) -> bool {
    if buffer.len() < 14 {
        return false;
    }
    let file_size = read_u32_le(buffer, 2);
    if file_size != 0 && file_size != 0xffff_ffff && u64::from(file_size) > buffer.len() as u64 {
        return false;
    }
    if read_u32_le(buffer, 6) != 0 {
        return false;
    }
    let pixel_offset = read_u32_le(buffer, 10);
    pixel_offset >= 14 && u64::from(pixel_offset) <= buffer.len() as u64
}

fn detect_from_magic(buffer: &[u8]) -> Option<&'static str> {
    if buffer.len() < 4 {
        return None;
    }
    let starts_with =
        |bytes: &[u8], offset: usize| buffer.get(offset..offset + bytes.len()) == Some(bytes);

    if starts_with(&[0x89, 0x50, 0x4e, 0x47], 0) {
        return Some("image/png");
    }
    if starts_with(&[0xff, 0xd8, 0xff], 0) {
        return Some("image/jpeg");
    }
    if is_plausible_gif(buffer) {
        return Some("image/gif");
    }
    if starts_with(b"RIFF", 0) && starts_with(b"WEBP", 8) {
        return Some("image/webp");
    }
    if starts_with(b"BM", 0) && is_plausible_bmp(buffer) {
        return Some("image/bmp");
    }
    if starts_with(&[0x49, 0x49, 0x2a, 0x00], 0) || starts_with(&[0x4d, 0x4d, 0x00, 0x2a], 0) {
        return Some("image/tiff");
    }
    if starts_with(b"ftyp", 4) {
        let brand = buffer.get(8..12).unwrap_or(&[]);
        if brand.starts_with(b"qt") {
            return Some("video/quicktime");
        }
        if brand.starts_with(b"avif") || brand.starts_with(b"avis") {
            return Some("image/avif");
        }
        if brand.starts_with(b"M4A") {
            return Some("audio/mp4");
        }
        if matches!(
            brand,
            b"heic" | b"heix" | b"hevc" | b"hevx" | b"heim" | b"heis" | b"mif1" | b"msf1"
        ) {
            return Some("image/heic");
        }
        return Some("video/mp4");
    }
    if starts_with(b"%PDF", 0) {
        return Some("application/pdf");
    }
    if is_plausible_id3(buffer) || starts_with(&[0xff, 0xfb], 0) || starts_with(&[0xff, 0xf3], 0) {
        return Some("audio/mpeg");
    }
    if starts_with(b"RIFF", 0) && starts_with(b"WAVE", 8) {
        return Some("audio/wav");
    }
    if starts_with(b"OggS", 0) {
        return Some("audio/ogg");
    }
    if starts_with(b"fLaC", 0) {
        return Some("audio/flac");
    }
    if starts_with(&[0x1a, 0x45, 0xdf, 0xa3], 0) {
        return Some("video/webm");
    }
    None
}

/// Sniff a MIME type from magic bytes.
///
/// Falls back to a validated `fallback`, then to `application/octet-stream`.
pub fn sniff_mime(buffer: &[u8], fallback: Option<&str>) -> String {
    if let Some(detected) = detect_from_magic(buffer) {
        return detected.to_string();
    }
    fallback
        .and_then(normalise_mime_type)
        .unwrap_or_else(|| "application/octet-stream".to_string())
}
