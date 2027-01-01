//! Content classification at capture (design §3.2, rules 2–5).
//!
//! Rule 1 (path class: ignored/volatile paths) is a capture-side concern and
//! lives outside this module. These rules decide the [`ContentKind`] of a path
//! that is tracked.

use serde::{Deserialize, Serialize};

use crate::dirop::RelPath;
use crate::sheet::ContentKind;

/// A small glob: `*` matches any run without `/`, `?` matches one character
/// without `/`, and `**` matches any run including `/`. A pattern with no `/`
/// matches only the basename (§3.2 explicit patterns are file-name oriented).
///
/// Matching is case-sensitive; filesystem-specific case folding happens during
/// path normalization at capture, before a [`RelPath`] is built.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "String", into = "String")]
pub struct Pattern {
    raw: String,
    chars: Vec<char>,
    basename_only: bool,
    literal: bool,
}

impl Pattern {
    pub fn new(pattern: impl Into<String>) -> Self {
        let raw = pattern.into();
        let basename_only = !raw.contains('/');
        let literal = !raw.contains(['*', '?']);
        Self {
            chars: raw.chars().collect(),
            raw,
            basename_only,
            literal,
        }
    }

    pub fn as_str(&self) -> &str {
        &self.raw
    }

    /// `true` if `path` matches this pattern under the basename rule.
    pub fn matches(&self, path: &RelPath) -> bool {
        let text = if self.basename_only {
            path.as_str()
                .rsplit('/')
                .next()
                .unwrap_or_else(|| path.as_str())
        } else {
            path.as_str()
        };
        if self.literal {
            return text == self.raw;
        }
        if self.chars.is_empty() {
            return text.is_empty();
        }
        let text: Vec<char> = text.chars().collect();
        glob_match(&self.chars, &text)
    }
}

impl From<String> for Pattern {
    fn from(raw: String) -> Self {
        Pattern::new(raw)
    }
}

impl From<&str> for Pattern {
    fn from(raw: &str) -> Self {
        Pattern::new(raw)
    }
}

impl From<Pattern> for String {
    fn from(pattern: Pattern) -> Self {
        pattern.raw
    }
}

impl std::fmt::Display for Pattern {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.raw)
    }
}

/// Classification rules from `[classify]` (§3.2, §6.2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ClassifyRules {
    /// Stored as `Whole{TextLww}`, excluded from selective undo and hazards.
    pub lww: Vec<Pattern>,
    /// Force [`ContentKind::Binary`].
    pub binary: Vec<Pattern>,
    /// Force [`ContentKind::Text`] for valid UTF-8. Non-UTF-8 bytes fall back
    /// to [`ContentKind::Binary`] so the `Text ⇒ UTF-8` invariant (§3.1) holds.
    pub text: Vec<Pattern>,
    /// Text larger than this many bytes is stored as `Whole{TextLww}`.
    pub max_text_bytes: u64,
}

impl Default for ClassifyRules {
    fn default() -> Self {
        Self {
            lww: [
                "Cargo.lock",
                "package-lock.json",
                "pnpm-lock.yaml",
                "yarn.lock",
                "go.sum",
                "*.min.js",
                "*.map",
            ]
            .into_iter()
            .map(Pattern::from)
            .collect(),
            binary: Vec::new(),
            text: Vec::new(),
            max_text_bytes: 2 * 1024 * 1024,
        }
    }
}

impl ClassifyRules {
    /// Rules with no patterns and the default size threshold.
    pub fn empty() -> Self {
        Self {
            lww: Vec::new(),
            binary: Vec::new(),
            text: Vec::new(),
            max_text_bytes: 2 * 1024 * 1024,
        }
    }
}

/// Classify one tracked path at capture (§3.2 rules 2–5).
///
/// Precedence, first match wins:
/// 1. explicit `lww`, `binary`, then `text` patterns (in that order); a
///    `text` pattern forces `Text` only for valid UTF-8 (NUL is allowed when
///    forced) and yields `Binary` for non-UTF-8 bytes, preserving the
///    `Text ⇒ UTF-8` invariant;
/// 2. oversize valid text becomes `TextLww`;
/// 3. valid UTF-8 without NUL is `Text`, anything else is `Binary`.
///
/// Symlinks are structural and resolve to [`ContentKind::Symlink`] ahead of
/// the pattern and content rules: rule 5 is categorical ("stored as
/// `Whole{Symlink}`"), and a symlink's target bytes must never enter the Fugue
/// tree or be materialized as a regular file.
pub fn classify(
    path: &RelPath,
    bytes: &[u8],
    is_symlink: bool,
    rules: &ClassifyRules,
) -> ContentKind {
    if is_symlink {
        return ContentKind::Symlink;
    }
    if rules.lww.iter().any(|pattern| pattern.matches(path)) {
        return ContentKind::TextLww;
    }
    if rules.binary.iter().any(|pattern| pattern.matches(path)) {
        return ContentKind::Binary;
    }
    if rules.text.iter().any(|pattern| pattern.matches(path)) {
        return if std::str::from_utf8(bytes).is_ok() {
            ContentKind::Text
        } else {
            ContentKind::Binary
        };
    }

    let is_utf8_text = std::str::from_utf8(bytes).is_ok() && !bytes.contains(&0);
    if !is_utf8_text {
        return ContentKind::Binary;
    }
    if bytes.len() as u64 > rules.max_text_bytes {
        return ContentKind::TextLww;
    }
    ContentKind::Text
}

/// Glob match over Unicode scalar values. `*` never crosses `/`; `**` may.
/// `**/` also matches zero directory segments (so `src/**/*.rs` matches
/// `src/a.rs` as well as `src/x/a.rs`).
fn glob_match(pattern: &[char], text: &[char]) -> bool {
    let n = pattern.len();
    let m = text.len();
    let width = m + 1;
    let mut dp = vec![false; (n + 1) * width];
    dp[n * width + m] = true;

    for i in (0..n).rev() {
        for j in (0..=m).rev() {
            let matched = match pattern[i] {
                '*' if i + 1 < n && pattern[i + 1] == '*' => {
                    let after = i + 2;
                    // `**` consumes zero characters. `**/` additionally matches
                    // zero directories by consuming the slash with it.
                    let mut yes = dp[after * width + j];
                    if after < n && pattern[after] == '/' {
                        yes |= dp[(after + 1) * width + j];
                    }
                    // Or consume one character and keep `**` active.
                    if j < m {
                        yes |= dp[i * width + j + 1];
                    }
                    yes
                }
                '*' => {
                    // Zero characters, or one character that is not a `/`.
                    let mut yes = dp[(i + 1) * width + j];
                    if j < m && text[j] != '/' {
                        yes |= dp[i * width + j + 1];
                    }
                    yes
                }
                '?' => j < m && text[j] != '/' && dp[(i + 1) * width + j + 1],
                literal => j < m && text[j] == literal && dp[(i + 1) * width + j + 1],
            };
            dp[i * width + j] = matched;
        }
    }
    dp[0]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(s: &str) -> RelPath {
        RelPath::new(s).unwrap()
    }

    #[test]
    fn star_does_not_cross_slash() {
        let pattern = Pattern::new("src/*.rs");
        assert!(pattern.matches(&p("src/lib.rs")));
        assert!(!pattern.matches(&p("src/nested/lib.rs")));
    }

    #[test]
    fn starstar_crosses_slash() {
        let pattern = Pattern::new("src/**/*.rs");
        assert!(pattern.matches(&p("src/lib.rs")));
        assert!(pattern.matches(&p("src/a/lib.rs")));
        assert!(pattern.matches(&p("src/a/b/lib.rs")));
        assert!(!pattern.matches(&p("other/lib.rs")));
        assert!(!pattern.matches(&p("src/lib.rs.bak")));
    }

    #[test]
    fn question_mark_is_one_char() {
        let pattern = Pattern::new("a?c");
        assert!(pattern.matches(&p("abc")));
        assert!(pattern.matches(&p("aéc")));
        assert!(!pattern.matches(&p("ac")));
        assert!(!pattern.matches(&p("a/c")));
    }

    #[test]
    fn basename_only_without_slash() {
        let pattern = Pattern::new("*.min.js");
        assert!(pattern.matches(&p("a.min.js")));
        assert!(pattern.matches(&p("deep/dir/a.min.js")));
        assert!(!pattern.matches(&p("deep/.min.js/x")));
    }

    #[test]
    fn literal_contains_dots() {
        let pattern = Pattern::new("Cargo.lock");
        assert!(pattern.matches(&p("Cargo.lock")));
        assert!(pattern.matches(&p("vendor/Cargo.lock")));
        assert!(!pattern.matches(&p("CargoXlock")));
        assert!(!pattern.matches(&p("Cargo.lockX")));
    }

    #[test]
    fn starstar_matches_everything_including_slash() {
        let pattern = Pattern::new("**");
        assert!(pattern.matches(&p("anything/at/all")));
        assert!(pattern.matches(&p("x")));
    }

    #[test]
    fn trailing_star_matches_rest() {
        let pattern = Pattern::new("gen/**");
        assert!(pattern.matches(&p("gen/a.rs")));
        assert!(!pattern.matches(&p("other/a.rs")));
    }

    #[test]
    fn patterns_round_trip_through_string() {
        let pattern = Pattern::new("src/**/*.rs");
        let raw: String = pattern.clone().into();
        assert_eq!(raw, "src/**/*.rs");
        assert_eq!(Pattern::from(raw), pattern);
        assert_eq!(pattern.to_string(), "src/**/*.rs");
    }

    #[test]
    fn default_rules_match_spec() {
        let rules = ClassifyRules::default();
        assert_eq!(rules.max_text_bytes, 2_097_152);
        let names: Vec<&str> = rules.lww.iter().map(Pattern::as_str).collect();
        assert_eq!(
            names,
            [
                "Cargo.lock",
                "package-lock.json",
                "pnpm-lock.yaml",
                "yarn.lock",
                "go.sum",
                "*.min.js",
                "*.map",
            ]
        );
        assert!(rules.binary.is_empty());
        assert!(rules.text.is_empty());
        assert_eq!(ClassifyRules::empty().lww, Vec::<Pattern>::new());
    }

    #[test]
    fn default_lww_matches_basename_anywhere() {
        let rules = ClassifyRules::default();
        assert_eq!(
            classify(&p("vendor/Cargo.lock"), b"text", false, &rules),
            ContentKind::TextLww
        );
        assert_eq!(
            classify(&p("dist/app.min.js"), b"text", false, &rules),
            ContentKind::TextLww
        );
    }
}
