//! Node-free Conventional Commit gate for this repository.
//!
//! Replaces the former `commitlint.config.mjs`, `scripts/lint-commit-base.mjs`
//! and `scripts/lint-commit-range.mjs` trio. The rules mirror the old
//! `@commitlint/config-conventional` configuration:
//!
//! * header `type(scope)!: subject`, at most 100 characters (the
//!   `@commitlint/config-conventional` default, which the existing branch
//!   history needs);
//! * types: feat, fix, perf, refactor, docs, test, build, ci, chore, revert;
//! * scopes: the project module list plus `rust`, `plan` and `spec`; a missing
//!   scope is only a warning, an unknown scope is an error;
//! * lowercase type/scope, a non-empty subject that starts lowercase and has no
//!   trailing period;
//! * body and footer separated from the header/body by a blank line, body lines
//!   at most 72 characters, footer lines at most 100.
//!
//! Nothing is silently exempt: `Merge branch ...`, `Merge pull request ...` and
//! `Revert ...` subjects are rejected exactly like any other non-conventional
//! subject, so merge commits must carry a conventional subject themselves.
//!
//! Usage:
//!   lint-commits --head [revision]              lint one commit (default HEAD)
//!   lint-commits --range <from> <to>            lint every commit in a range
//!   lint-commits <from> <to>                    same as --range
//!   lint-commits --message "<subject>"          lint a raw message (PR titles)
//!   lint-commits --message-file <path>          lint a message file
//!   lint-commits --pushed <base> <head> [candidates...]
//!       Resolve the event's base hint the way CI needs it (the hint may be
//!       empty, all zeros, unfetched or introduce nothing), then lint the
//!       commits the pushed revision introduced, merges included. The optional
//!       candidates default to `origin/main` and `main`.
//!
//! `--head` and `--range` read the raw message through `git cat-file commit`, so
//! editor or shell rewriting cannot change what is checked.

use std::path::PathBuf;
use std::process::{Command, ExitCode};

const TYPES: &[&str] = &[
    "feat", "fix", "perf", "refactor", "docs", "test", "build", "ci", "chore", "revert",
];

const SCOPES: &[&str] = &[
    "openai",
    "anthropic",
    "responses",
    "models",
    "streaming",
    "media",
    "reasoning",
    "tools",
    "upstream",
    "sessions",
    "events",
    "auth",
    "config",
    "server",
    "metrics",
    "docs",
    "deps",
    "build",
    "ci",
    "release",
    "rust",
    "plan",
    "spec",
];

const HEADER_MAX: usize = 100;
const BODY_MAX: usize = 72;
const FOOTER_MAX: usize = 100;

#[derive(Debug, Default, PartialEq, Eq)]
struct Outcome {
    errors: Vec<String>,
    warnings: Vec<String>,
}

impl Outcome {
    fn error(&mut self, message: impl Into<String>) {
        self.errors.push(message.into());
    }

    fn warning(&mut self, message: impl Into<String>) {
        self.warnings.push(message.into());
    }

    fn is_valid(&self) -> bool {
        self.errors.is_empty()
    }
}

/// One parsed Conventional Commit header.
#[derive(Debug, PartialEq, Eq)]
struct Header<'a> {
    kind: &'a str,
    scope: Option<&'a str>,
    subject: &'a str,
}

fn parse_header(header: &str) -> Result<Header<'_>, String> {
    if header.trim() != header {
        return Err("header must not have leading or trailing whitespace".to_owned());
    }
    let (prefix, subject) = header
        .split_once(": ")
        .ok_or_else(|| "header must be `<type>(<scope>): <subject>`".to_owned())?;
    let prefix = prefix.strip_suffix('!').unwrap_or(prefix);
    let (kind, scope) = match prefix.split_once('(') {
        Some((kind, rest)) => {
            let scope = rest
                .strip_suffix(')')
                .ok_or_else(|| "scope must end with `)` before `: `".to_owned())?;
            if scope.contains(['(', ')']) {
                return Err("scope must not contain parentheses".to_owned());
            }
            (kind, Some(scope))
        }
        None => (prefix, None),
    };
    if kind.is_empty() {
        return Err("type may not be empty".to_owned());
    }
    Ok(Header {
        kind,
        scope,
        subject,
    })
}

/// True when a line starts a Conventional Commit footer token.
fn is_footer_line(line: &str) -> bool {
    if line.starts_with("BREAKING CHANGE: ") || line.starts_with("BREAKING-CHANGE: ") {
        return true;
    }
    let Some((token, _)) = line.split_once(": ").or_else(|| line.split_once(" #")) else {
        return false;
    };
    !token.is_empty()
        && token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
}

/// Lint one raw commit message (subject plus optional body/footer).
fn lint_message(message: &str) -> Outcome {
    let mut outcome = Outcome::default();
    let normalized = message.replace("\r\n", "\n").replace('\r', "\n");
    let normalized = normalized.trim_end_matches('\n');
    let mut lines = normalized.split('\n');
    let Some(header_line) = lines.next() else {
        outcome.error("message is empty");
        return outcome;
    };
    if header_line.is_empty() {
        outcome.error("message is empty");
        return outcome;
    }

    if header_line.chars().count() > HEADER_MAX {
        outcome.error(format!(
            "header is {} characters; the maximum is {HEADER_MAX}",
            header_line.chars().count()
        ));
    }

    match parse_header(header_line) {
        Ok(header) => {
            if header.kind.chars().any(char::is_uppercase) {
                outcome.error("type must be lower-case");
            }
            if !TYPES.contains(&header.kind) {
                outcome.error(format!(
                    "type `{}` is not one of: {}",
                    header.kind,
                    TYPES.join(", ")
                ));
            }
            match header.scope {
                None => {
                    outcome.warning("scope is empty; add one unless the change is repository-wide")
                }
                Some(scope) => {
                    if scope.chars().any(char::is_uppercase) {
                        outcome.error("scope must be lower-case");
                    }
                    if !SCOPES.contains(&scope) {
                        outcome.error(format!(
                            "scope `{scope}` is not one of: {}",
                            SCOPES.join(", ")
                        ));
                    }
                }
            }
            if header.subject.is_empty() {
                outcome.error("subject may not be empty");
            } else {
                if header.subject.ends_with('.') {
                    outcome.error("subject must not end with a period");
                }
                let first = header.subject.chars().next().expect("non-empty subject");
                if first.is_uppercase() {
                    outcome.error("subject must start lower-case (imperative mood)");
                }
            }
        }
        Err(error) => outcome.error(error),
    }

    let rest: Vec<&str> = lines.collect();
    if rest.is_empty() {
        return outcome;
    }
    if !rest[0].is_empty() {
        outcome.error("body/footer must be separated from the header by a blank line");
    }

    // Group the remaining lines into paragraphs. The footer is the final run
    // of paragraphs whose first line is a footer token.
    let mut paragraphs: Vec<Vec<&str>> = Vec::new();
    let mut current: Vec<&str> = Vec::new();
    for line in &rest {
        if line.trim().is_empty() {
            if !current.is_empty() {
                paragraphs.push(std::mem::take(&mut current));
            }
        } else {
            current.push(line);
        }
    }
    if !current.is_empty() {
        paragraphs.push(current);
    }

    // Only the final footer block is a footer: walk backwards over the
    // trailing paragraphs whose first line is a footer token. A trailing
    // `Note: ...` paragraph therefore counts as footer (100-char limit);
    // prose in the body stays body when a later paragraph does not start with
    // a footer token.
    let mut footer_start = paragraphs.len();
    for index in (0..paragraphs.len()).rev() {
        if is_footer_line(paragraphs[index][0]) {
            footer_start = index;
        } else {
            break;
        }
    }
    let footer_start = (footer_start < paragraphs.len()).then_some(footer_start);
    let (body_paragraphs, footer_paragraphs) = match footer_start {
        Some(index) => (&paragraphs[..index], &paragraphs[index..]),
        None => (&paragraphs[..], &[][..]),
    };

    for paragraph in body_paragraphs {
        for line in paragraph {
            if line.chars().count() > BODY_MAX {
                outcome.error(format!(
                    "body line is {} characters; the maximum is {BODY_MAX}: {}",
                    line.chars().count(),
                    line
                ));
            }
        }
    }
    for paragraph in footer_paragraphs {
        for line in paragraph {
            if line.chars().count() > FOOTER_MAX {
                outcome.error(format!(
                    "footer line is {} characters; the maximum is {FOOTER_MAX}: {}",
                    line.chars().count(),
                    line
                ));
            }
        }
    }
    outcome
}

// ---------------------------------------------------------------------- git ---

fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

fn git_stdout(args: &[&str]) -> Result<String, String> {
    let output = Command::new("git")
        .args(args)
        .output()
        .map_err(|error| format!("could not run git: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "git {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

fn commit_of(revision: &str) -> String {
    if revision.is_empty() {
        return String::new();
    }
    git(&[
        "rev-parse",
        "--verify",
        "--quiet",
        &format!("{revision}^{{commit}}"),
    ])
    .unwrap_or_default()
}

fn added_by(base: &str, head: &str) -> u64 {
    git(&["rev-list", "--count", &format!("{base}..{head}")])
        .and_then(|count| count.parse().ok())
        .unwrap_or(0)
}

fn common_ancestor(candidate: &str, head: &str) -> String {
    let commit = commit_of(candidate);
    if commit.is_empty() {
        return String::new();
    }
    git(&["merge-base", &commit, head]).unwrap_or_default()
}

/// Resolve the floor of a lint range from a CI base hint and a head revision.
/// Returns `None` only when the head is a root commit with no usable floor.
fn resolve_base(base_hint: &str, head: &str, candidates: &[String]) -> String {
    let head_commit = commit_of(head);
    if head_commit.is_empty() {
        return String::new();
    }
    let mut floors = vec![commit_of(base_hint)];
    for candidate in candidates {
        floors.push(common_ancestor(candidate, &head_commit));
    }
    for floor in floors {
        if !floor.is_empty() && added_by(&floor, &head_commit) > 0 {
            return floor;
        }
    }
    commit_of(&format!("{head_commit}^"))
}

/// Raw commit message for one revision, exactly as git stores it.
fn message_of(revision: &str) -> Result<String, String> {
    let raw = git_stdout(&["cat-file", "commit", revision])?;
    let (_, message) = raw
        .split_once("\n\n")
        .ok_or_else(|| format!("commit {revision} has no message separator"))?;
    Ok(message.to_owned())
}

fn revisions_in_range(from: &str, to: &str) -> Result<Vec<String>, String> {
    let output = git_stdout(&["rev-list", &format!("{from}..{to}")])?;
    Ok(output
        .split('\n')
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect())
}

// --------------------------------------------------------------------- main ---

enum Mode {
    Head(Option<String>),
    Range(String, String),
    Message(String),
    MessageFile(PathBuf),
    Pushed {
        base: String,
        head: String,
        candidates: Vec<String>,
    },
}

fn usage() -> &'static str {
    "usage: lint-commits --head [revision] | --range <from> <to> | <from> <to> | \
     --message \"<subject>\" | --message-file <path> | --pushed <base> <head> [candidate...]"
}

fn parse_args(args: &[String]) -> Result<Mode, String> {
    let Some(first) = args.first() else {
        return Err(usage().to_owned());
    };
    match first.as_str() {
        "--help" | "-h" => Err(usage().to_owned()),
        "--head" => match args.get(1) {
            None => Ok(Mode::Head(None)),
            Some(revision) if revision.starts_with("--") => Err(usage().to_owned()),
            Some(revision) => Ok(Mode::Head(Some(revision.clone()))),
        },
        "--range" => match (args.get(1), args.get(2)) {
            (Some(from), Some(to)) if args.len() == 3 => Ok(Mode::Range(from.clone(), to.clone())),
            _ => Err(usage().to_owned()),
        },
        "--message" => match args.get(1) {
            Some(message) if args.len() == 2 => Ok(Mode::Message(message.clone())),
            _ => Err(usage().to_owned()),
        },
        "--message-file" => match args.get(1) {
            Some(path) if args.len() == 2 => Ok(Mode::MessageFile(PathBuf::from(path))),
            _ => Err(usage().to_owned()),
        },
        "--pushed" => match (args.get(1), args.get(2)) {
            (Some(base), Some(head)) => Ok(Mode::Pushed {
                base: base.clone(),
                head: head.clone(),
                candidates: args[3..].to_vec(),
            }),
            _ => Err(usage().to_owned()),
        },
        _ if args.len() == 2 && !first.starts_with("--") => {
            Ok(Mode::Range(first.clone(), args[1].clone()))
        }
        _ => Err(usage().to_owned()),
    }
}

struct Target {
    revision: Option<String>,
    message: String,
}

fn run(mode: Mode) -> Result<(), (u8, String)> {
    let targets: Vec<Target> = match mode {
        Mode::Message(message) => vec![Target {
            revision: None,
            message: format!("{message}\n"),
        }],
        Mode::MessageFile(path) => {
            let message = std::fs::read_to_string(&path)
                .map_err(|error| (2u8, format!("cannot read {}: {error}", path.display())))?;
            vec![Target {
                revision: None,
                message,
            }]
        }
        Mode::Head(revision) => {
            let revision = revision.unwrap_or_else(|| "HEAD".to_owned());
            let message = message_of(&revision).map_err(|error| (2u8, error))?;
            vec![Target {
                revision: Some(revision),
                message,
            }]
        }
        Mode::Range(from, to) => {
            let revisions = revisions_in_range(&from, &to).map_err(|error| (2u8, error))?;
            if revisions.is_empty() {
                println!("No commits in {from}..{to}; nothing to lint.");
                return Ok(());
            }
            revisions
                .into_iter()
                .map(|revision| {
                    let message = message_of(&revision).map_err(|error| (2u8, error))?;
                    Ok(Target {
                        revision: Some(revision),
                        message,
                    })
                })
                .collect::<Result<Vec<_>, (u8, String)>>()?
        }
        Mode::Pushed {
            base,
            head,
            candidates,
        } => {
            let head_commit = commit_of(&head);
            if head_commit.is_empty() {
                return Err((
                    2,
                    format!("lint-commits: {head} is not a commit in this repository"),
                ));
            }
            let candidates = if candidates.is_empty() {
                vec!["origin/main".to_owned(), "main".to_owned()]
            } else {
                candidates
            };
            let floor = resolve_base(&base, &head_commit, &candidates);
            if floor.is_empty() {
                println!("No usable base revision; linting the pushed commit only.");
                let message = message_of(&head_commit).map_err(|error| (2u8, error))?;
                vec![Target {
                    revision: Some(head_commit),
                    message,
                }]
            } else {
                println!("Linting the commit range {floor}..{head_commit}");
                let revisions =
                    revisions_in_range(&floor, &head_commit).map_err(|error| (2u8, error))?;
                revisions
                    .into_iter()
                    .map(|revision| {
                        let message = message_of(&revision).map_err(|error| (2u8, error))?;
                        Ok(Target {
                            revision: Some(revision),
                            message,
                        })
                    })
                    .collect::<Result<Vec<_>, (u8, String)>>()?
            }
        }
    };

    let mut failures = 0u32;
    for target in &targets {
        let outcome = lint_message(&target.message);
        let subject = target.message.lines().next().unwrap_or_default();
        let guessed = target
            .revision
            .as_deref()
            .map(|revision| format!(" {}", &revision[..revision.len().min(7)]))
            .unwrap_or_default();
        if outcome.is_valid() {
            let suffix = if outcome.warnings.is_empty() {
                String::new()
            } else {
                format!(" ({} warning(s))", outcome.warnings.len())
            };
            println!("✔ {subject}{guessed}{suffix}");
            for warning in &outcome.warnings {
                eprintln!("    warning: {warning}");
            }
        } else {
            failures += 1;
            eprintln!("✖ {subject}{guessed}");
            for error in &outcome.errors {
                eprintln!("    {error}");
            }
            for warning in &outcome.warnings {
                eprintln!("    warning: {warning}");
            }
        }
    }

    if failures > 0 {
        return Err((
            1,
            format!("\n✖ {failures} commit message(s) do not follow CONTRIBUTING.md."),
        ));
    }
    println!(
        "\n✔ all {} commit message(s) follow CONTRIBUTING.md.",
        targets.len()
    );
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mode = match parse_args(&args) {
        Ok(mode) => mode,
        Err(message) => {
            eprintln!("{message}");
            return ExitCode::from(2);
        }
    };
    match run(mode) {
        Ok(()) => ExitCode::SUCCESS,
        Err((code, message)) => {
            eprintln!("{message}");
            ExitCode::from(code)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_conventional_headers_and_rust_scope() {
        for message in [
            "feat(rust): add golden fixture replay",
            "chore(rust): switch runtime and packaging to Rust",
            "fix(upstream): track the spawned server so shutdown terminates it",
            "docs(docs): rewrite the architecture guide",
            "docs(plan): add Rust rewrite implementation plan",
            "docs(spec): add Rust rewrite design",
            "refactor: drop legacy node runtime",
            "fix(upstream)!: stop accepting legacy session files",
        ] {
            let outcome = lint_message(message);
            assert!(outcome.is_valid(), "{message}: {:?}", outcome.errors);
        }
    }

    #[test]
    fn accepts_multiline_body_and_footer() {
        let message = "fix(upstream): track the spawned server so shutdown terminates it\n\n\
                       The child handle was never stored, so stop() had nothing to kill\n\
                       and every restart leaked a listener on the internal port.\n\n\
                       Refs: #12\n";
        let outcome = lint_message(message);
        assert!(outcome.is_valid(), "{:?}", outcome.errors);
    }

    #[test]
    fn rejects_merge_and_revert_default_subjects_without_exemption() {
        for message in [
            "Merge branch 'main' into feat/rust-rewrite-impl",
            "Merge pull request #12 from someone/branch",
            "Revert \"fix(upstream): track the spawned server\"",
        ] {
            assert!(!lint_message(message).is_valid(), "{message} must fail");
        }
        assert!(
            lint_message("revert: stop tracking the spawned server\n\nRefs: abc1234").is_valid()
        );
    }

    #[test]
    fn rejects_unknown_type_and_scope() {
        assert!(!lint_message("update(server): rework routes").is_valid());
        assert!(!lint_message("feat(unknown): add endpoint").is_valid());
        assert!(lint_message("feat(server): add endpoint").is_valid());
    }

    #[test]
    fn missing_scope_is_only_a_warning() {
        let outcome = lint_message("chore: refresh the ignore rules");
        assert!(outcome.is_valid(), "{:?}", outcome.errors);
        assert_eq!(outcome.warnings.len(), 1);
    }

    #[test]
    fn enforces_header_and_body_limits() {
        let long_header = format!("feat(server): {}", "a".repeat(100));
        assert!(!lint_message(&long_header).is_valid());
        let long_body = format!("feat(server): add a route\n\n{}", "a".repeat(73));
        assert!(!lint_message(&long_body).is_valid());
        let ok_body = format!("feat(server): add a route\n\n{}", "a".repeat(72));
        assert!(lint_message(&ok_body).is_valid());
    }

    #[test]
    fn enforces_subject_case_period_and_blank_lines() {
        assert!(!lint_message("feat(server): Add a route").is_valid());
        assert!(!lint_message("feat(server): add a route.").is_valid());
        assert!(!lint_message("feat(server): add a route\nbody without blank line").is_valid());
    }

    #[test]
    fn body_prose_with_colons_is_not_a_misplaced_footer() {
        for message in [
            "feat(server): add a route\n\nNote: this explains the route.\nThe next line is prose.",
            "feat(server): add a route\n\nbody line\nNote: still body prose\nRefs: #1",
            "feat(server): add a route\n\nNote: a body paragraph.\n\nRefs: #12",
            "feat(server): add a route\n\nNote: first paragraph.\n\nAnother body paragraph.\n\nRefs: #12",
        ] {
            let outcome = lint_message(message);
            assert!(
                outcome.is_valid(),
                "{message}: {:?}",
                outcome.errors
            );
        }
    }

    #[test]
    fn footer_token_classification_covers_trailing_note_and_earlier_body_prose() {
        // A trailing paragraph whose first line is `Token: ...` is footer:
        // 73 characters is valid for footer (100) but would fail body (72).
        let trailing_note = format!("feat(server): add a route\n\nNote: {}", "a".repeat(67));
        let outcome = lint_message(&trailing_note);
        assert!(
            outcome.is_valid(),
            "trailing Note paragraph uses the footer limit: {:?}",
            outcome.errors
        );
        let long_trailing_note = format!("feat(server): add a route\n\nNote: {}", "a".repeat(95));
        let outcome = lint_message(&long_trailing_note);
        assert!(
            outcome
                .errors
                .iter()
                .any(|error| error.starts_with("footer line is 101 characters")),
            "trailing Note paragraph over the footer limit fails as footer: {:?}",
            outcome.errors
        );

        // The same prose stays body when a later paragraph is not footer.
        let body_note = format!(
            "feat(server): add a route\n\nNote: {}\n\nMore body prose.",
            "a".repeat(67)
        );
        let outcome = lint_message(&body_note);
        assert!(
            outcome
                .errors
                .iter()
                .any(|error| error.starts_with("body line is 73 characters")),
            "non-trailing Note prose uses the body limit: {:?}",
            outcome.errors
        );
    }

    #[test]
    fn final_footer_block_uses_the_footer_limit() {
        let body_note = format!(
            "feat(server): add a route\n\nNote: {}\n\nMore body prose.\n\nRefs: #12",
            "a".repeat(67)
        );
        let outcome = lint_message(&body_note);
        assert!(
            outcome
                .errors
                .iter()
                .any(|error| error.starts_with("body line is 73 characters")),
            "prose after a colon is a body line: {:?}",
            outcome.errors
        );

        let long_footer = format!(
            "feat(server): add a route\n\nbody line\n\nRefs: {}",
            "a".repeat(100)
        );
        let outcome = lint_message(&long_footer);
        assert!(
            outcome
                .errors
                .iter()
                .any(|error| error.starts_with("footer line is 106 characters")),
            "the final footer block uses the footer limit: {:?}",
            outcome.errors
        );
    }

    #[test]
    fn header_parser_understands_breaking_marker() {
        let header = parse_header("feat(config)!: require an explicit api key").unwrap();
        assert_eq!(
            header,
            Header {
                kind: "feat",
                scope: Some("config"),
                subject: "require an explicit api key",
            }
        );
    }
}
