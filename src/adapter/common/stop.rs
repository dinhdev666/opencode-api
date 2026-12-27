//! Caller-supplied stop delimiters, shared by every surface that honours them.
//!
//! Port of `src/adapter/common/stop.ts`. The caps and the streaming filter are
//! kept byte-for-byte compatible with the TypeScript implementation; indices
//! are UTF-16 code units, the unit `String.prototype.length` measures.
#![allow(clippy::result_large_err)]

use crate::errors::ApiError;

/// Maximum number of delimiters one request may declare.
pub const MAX_STOP_SEQUENCES: usize = 16;

/// Maximum length, in UTF-16 code units, of one delimiter.
pub const MAX_STOP_SEQUENCE_LENGTH: usize = 256;

/// Maximum combined length, in UTF-16 code units, of all delimiters.
pub const MAX_STOP_SEQUENCE_CHARS: usize = 1024;

/// Input accepted by [`normalise_stop_sequences`]: one string, an array of
/// strings, or `None` for an absent field.
pub trait StopSequencesInput {
    fn into_stop_sequences(self) -> Vec<String>;
}

impl StopSequencesInput for &str {
    fn into_stop_sequences(self) -> Vec<String> {
        vec![self.to_string()]
    }
}

impl StopSequencesInput for String {
    fn into_stop_sequences(self) -> Vec<String> {
        vec![self]
    }
}

impl StopSequencesInput for &String {
    fn into_stop_sequences(self) -> Vec<String> {
        vec![self.clone()]
    }
}

impl<T: AsRef<str>> StopSequencesInput for Vec<T> {
    fn into_stop_sequences(self) -> Vec<String> {
        self.into_iter()
            .map(|entry| entry.as_ref().to_string())
            .collect()
    }
}

impl<T: AsRef<str>> StopSequencesInput for &Vec<T> {
    fn into_stop_sequences(self) -> Vec<String> {
        self.iter()
            .map(|entry| entry.as_ref().to_string())
            .collect()
    }
}

impl<T: AsRef<str>> StopSequencesInput for &[T] {
    fn into_stop_sequences(self) -> Vec<String> {
        self.iter()
            .map(|entry| entry.as_ref().to_string())
            .collect()
    }
}

impl<T: AsRef<str>, const N: usize> StopSequencesInput for [T; N] {
    fn into_stop_sequences(self) -> Vec<String> {
        self.into_iter()
            .map(|entry| entry.as_ref().to_string())
            .collect()
    }
}

impl<T: AsRef<str>, const N: usize> StopSequencesInput for &[T; N] {
    fn into_stop_sequences(self) -> Vec<String> {
        self.iter()
            .map(|entry| entry.as_ref().to_string())
            .collect()
    }
}

impl<T: StopSequencesInput> StopSequencesInput for Option<T> {
    fn into_stop_sequences(self) -> Vec<String> {
        match self {
            Some(value) => value.into_stop_sequences(),
            None => Vec::new(),
        }
    }
}

fn stop_error(param: &str, message: String) -> ApiError {
    ApiError::bad_request(message)
        .with_code("invalid_request")
        .with_param(param)
}

/// Normalise the `stop` / `stop_sequences` field of a request body.
///
/// Accepts the two spellings the OpenAI surfaces allow (a single string or an
/// array), drops empty entries and rejects a count, an entry length or a
/// combined length past the documented caps with `400 invalid_request` naming
/// `param`.
pub fn normalise_stop_sequences<V: StopSequencesInput>(
    value: V,
    param: &str,
) -> Result<Vec<String>, ApiError> {
    let sequences: Vec<String> = value
        .into_stop_sequences()
        .into_iter()
        .filter(|entry| !entry.is_empty())
        .collect();

    if sequences.len() > MAX_STOP_SEQUENCES {
        return Err(stop_error(
            param,
            format!(
                "`{}` accepts at most {} entries; {} were supplied.",
                param,
                MAX_STOP_SEQUENCES,
                sequences.len()
            ),
        ));
    }

    let mut total = 0usize;
    for sequence in &sequences {
        let length = sequence.encode_utf16().count();
        if length > MAX_STOP_SEQUENCE_LENGTH {
            return Err(stop_error(
                param,
                format!(
                    "`{}` entries may be at most {} characters long.",
                    param, MAX_STOP_SEQUENCE_LENGTH
                ),
            ));
        }
        total += length;
    }

    if total > MAX_STOP_SEQUENCE_CHARS {
        return Err(stop_error(
            param,
            format!(
                "`{}` may declare at most {} characters across all entries; {} were supplied.",
                param, MAX_STOP_SEQUENCE_CHARS, total
            ),
        ));
    }

    Ok(sequences)
}

/// KMP prefix-function table for one delimiter.
fn failure_table(sequence: &[u16]) -> Vec<usize> {
    let mut table = vec![0usize; sequence.len()];
    let mut matched = 0usize;
    for index in 1..sequence.len() {
        let code = sequence[index];
        while matched > 0 && sequence[matched] != code {
            matched = table[matched - 1];
        }
        if sequence[matched] == code {
            matched += 1;
        }
        table[index] = matched;
    }
    table
}

fn feed_states(sequences: &[Vec<u16>], failure: &[Vec<usize>], states: &mut [usize], text: &[u16]) {
    for &code in text {
        for pattern in 0..sequences.len() {
            let sequence = &sequences[pattern];
            let table = &failure[pattern];
            let mut state = states[pattern];
            while state > 0 && sequence[state] != code {
                state = table[state - 1];
            }
            if sequence[state] == code {
                state += 1;
            }
            if state == sequence.len() {
                state = table[sequence.len() - 1];
            }
            states[pattern] = state;
        }
    }
}

fn find_subsequence(haystack: &[u16], needle: &[u16]) -> Option<usize> {
    if needle.is_empty() {
        return Some(0);
    }
    if needle.len() > haystack.len() {
        return None;
    }
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn units_to_string(units: &[u16]) -> String {
    String::from_utf16_lossy(units)
}

/// Streaming `stop` enforcement, shared by every surface that honours
/// delimiters.
#[derive(Debug, Clone)]
pub struct StopFilter {
    sequences: Vec<Vec<u16>>,
    failure: Vec<Vec<usize>>,
    states: Vec<usize>,
    pending: Vec<u16>,
    matched: Option<String>,
}

impl StopFilter {
    /// Build a filter for the declared delimiters. Empty entries are dropped
    /// for parity with the buffered truncation.
    pub fn new<I, S>(sequences: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let sequences: Vec<Vec<u16>> = sequences
            .into_iter()
            .map(|entry| entry.as_ref().encode_utf16().collect::<Vec<u16>>())
            .filter(|sequence| !sequence.is_empty())
            .collect();
        let failure = sequences
            .iter()
            .map(|sequence| failure_table(sequence))
            .collect();
        let states = vec![0usize; sequences.len()];
        Self {
            sequences,
            failure,
            states,
            pending: Vec::new(),
            matched: None,
        }
    }

    /// True once a delimiter was seen; later text is dropped.
    pub fn was_stopped(&self) -> bool {
        self.matched.is_some()
    }

    /// Alias of [`StopFilter::was_stopped`].
    pub fn matched(&self) -> bool {
        self.was_stopped()
    }

    /// The delimiter that ended the turn, once one has matched.
    pub fn matched_sequence(&self) -> Option<&str> {
        self.matched.as_deref()
    }

    /// Feed a text delta; returns the text that became safe to emit.
    pub fn push(&mut self, delta: &str) -> String {
        if self.matched.is_some() || delta.is_empty() {
            return String::new();
        }
        let units: Vec<u16> = delta.encode_utf16().collect();
        if units.is_empty() {
            return String::new();
        }
        self.pending.extend_from_slice(&units);
        feed_states(&self.sequences, &self.failure, &mut self.states, &units);

        let hit = self.earliest_complete_match();
        let active_start = self.earliest_active_start();
        if let Some((hit_index, hit_pattern)) = hit {
            if active_start.is_none_or(|start| start > hit_index) {
                let visible = self.pending[..hit_index].to_vec();
                let matched = units_to_string(&self.sequences[hit_pattern]);
                self.pending.clear();
                self.states.fill(0);
                self.matched = Some(matched);
                return units_to_string(&visible);
            }
        }

        let cut = active_start.unwrap_or(match hit {
            Some((hit_index, _)) => hit_index,
            None => self.pending.len(),
        });
        if cut == 0 {
            return String::new();
        }
        let visible = self.pending[..cut].to_vec();
        let remaining: Vec<u16> = self.pending[cut..].to_vec();
        self.pending = remaining;
        self.states.fill(0);
        let current = self.pending.clone();
        feed_states(&self.sequences, &self.failure, &mut self.states, &current);
        units_to_string(&visible)
    }

    /// Release the held suffix once the turn ends without a match.
    pub fn finish(&mut self) -> String {
        if self.matched.is_some() {
            return String::new();
        }
        let hit = self.earliest_complete_match();
        if let Some((hit_index, hit_pattern)) = hit {
            let tail = self.pending[..hit_index].to_vec();
            let matched = units_to_string(&self.sequences[hit_pattern]);
            self.pending.clear();
            self.states.fill(0);
            self.matched = Some(matched);
            return units_to_string(&tail);
        }
        let tail = std::mem::take(&mut self.pending);
        self.states.fill(0);
        units_to_string(&tail)
    }

    fn earliest_active_start(&self) -> Option<usize> {
        let length = self.pending.len();
        let mut earliest: Option<usize> = None;
        for &state in &self.states {
            if state == 0 {
                continue;
            }
            let start = length - state;
            if earliest.is_none_or(|current| start < current) {
                earliest = Some(start);
            }
        }
        earliest
    }

    /// Earliest match; the longest sequence breaks a tie so the match is
    /// specific.
    fn earliest_complete_match(&self) -> Option<(usize, usize)> {
        let mut best: Option<(usize, usize)> = None;
        for (pattern, sequence) in self.sequences.iter().enumerate() {
            let Some(index) = find_subsequence(&self.pending, sequence) else {
                continue;
            };
            let replace = match best {
                None => true,
                Some((best_index, best_pattern)) => {
                    index < best_index
                        || (index == best_index
                            && sequence.len() > self.sequences[best_pattern].len())
                }
            };
            if replace {
                best = Some((index, pattern));
            }
        }
        best
    }
}

/// Alias matching the TypeScript class name.
pub type StopSequenceFilter = StopFilter;

/// Apply stop delimiters to a complete assistant text.
pub fn truncate_at_stop_sequence<T: AsRef<str>>(text: &str, sequences: &[T]) -> String {
    let mut first: Option<usize> = None;
    for sequence in sequences {
        let sequence = sequence.as_ref();
        if sequence.is_empty() {
            continue;
        }
        if let Some(at) = text.find(sequence) {
            if first.is_none_or(|current| at < current) {
                first = Some(at);
            }
        }
    }
    match first {
        Some(at) => text[..at].to_string(),
        None => text.to_string(),
    }
}

/// Plural alias for [`truncate_at_stop_sequence`].
pub fn truncate_at_stop_sequences<T: AsRef<str>>(text: &str, sequences: &[T]) -> String {
    truncate_at_stop_sequence(text, sequences)
}
