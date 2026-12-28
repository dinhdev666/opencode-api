//! Guards the hand-maintained environment documentation against drift.

use std::collections::BTreeSet;
use std::path::Path;

fn env_names(text: &str) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    let bytes = text.as_bytes();
    for (index, _) in text.match_indices("OPENCODE_") {
        let mut end = index + "OPENCODE_".len();
        while end < bytes.len()
            && (bytes[end].is_ascii_uppercase()
                || bytes[end].is_ascii_digit()
                || bytes[end] == b'_')
        {
            end += 1;
        }
        names.insert(text[index..end].to_string());
    }
    names
}

fn read(root: &Path, relative: &str) -> String {
    std::fs::read_to_string(root.join(relative)).unwrap_or_else(|error| {
        panic!("could not read {relative}: {error}");
    })
}

#[test]
fn documented_environment_variables_match_config_and_examples() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let source = env_names(&read(root, "src/config.rs"));
    let example = env_names(&read(root, ".env.example"));
    let configuration = env_names(&read(root, "docs/CONFIGURATION.md"));
    let readme_text = read(root, "README.md");
    let readme_table: String = readme_text
        .lines()
        .filter(|line| line.starts_with("| `OPENCODE_"))
        .collect::<Vec<_>>()
        .join("\n");
    let readme = env_names(&readme_table);
    assert_eq!(example, source, ".env.example env names drifted");
    assert_eq!(
        configuration, source,
        "docs/CONFIGURATION.md env names drifted"
    );
    assert_eq!(readme, source, "README.md env names drifted");
}
