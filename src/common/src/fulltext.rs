// Copyright 2026 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Text analysis shared by SQL predicates and full-text indexes.

use std::ops::ControlFlow;

use unicode_normalization::char::is_combining_mark;
use unicode_normalization::{IsNormalized, UnicodeNormalization, is_nfkc_quick};

use crate::types::{DataType, JsonbRef, ScalarRefImpl};
use crate::util::row_serde::OrderedRowSerde;
use crate::util::sort_util::OrderType;

pub const DEFAULT_ANALYZER: &str = "simple";

/// Tokens longer than this many bytes are truncated to it, at a char boundary.
///
/// The limit is the maximum word length of PostgreSQL text search. PostgreSQL ignores longer
/// words, but truncating them keeps documents with long words (e.g. hashes or long CJK runs)
/// searchable, and keeps such words in a query from being silently dropped.
pub const MAX_TOKEN_BYTES: usize = 2047;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Analyzer {
    /// Normalizes to Unicode NFKC, splits on characters that are neither alphanumeric nor
    /// combining marks, lowercases, and truncates tokens to [`MAX_TOKEN_BYTES`] bytes.
    Simple,
    /// Emits one overlapping, case-sensitive trigram per Unicode character, without normalization.
    Trigram,
}

impl Analyzer {
    /// Exact, case-sensitive name lookup. Returns None for unknown names.
    pub fn from_name(name: &str) -> Option<Self> {
        match name {
            "simple" => Some(Self::Simple),
            "trigram" => Some(Self::Trigram),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Simple => "simple",
            Self::Trigram => "trigram",
        }
    }

    /// Calls `f` with every token of `text`, in order.
    ///
    /// Simple analyzer: normalize `text` to Unicode NFKC, split on every char that is neither
    /// `char::is_alphanumeric()` nor a combining mark, lowercase each token with
    /// `str::to_lowercase`, skip empty tokens, and truncate tokens longer than
    /// [`MAX_TOKEN_BYTES`] bytes (measured after lowercasing) to the longest prefix that ends at a
    /// char boundary within the limit.
    ///
    /// NFKC makes canonically equivalent text (e.g. precomposed and decomposed accents) and
    /// compatibility forms (e.g. fullwidth letters and digits, ligatures) produce the same tokens.
    /// Combining marks stay in their word, since some (e.g. the Devanagari virama) are neither
    /// alphanumeric nor composed away by normalization.
    pub fn tokenize(self, text: &str, mut f: impl FnMut(&str)) {
        let _ = self.try_tokenize(text, &mut |token| {
            f(token);
            ControlFlow::Continue(())
        });
    }

    /// Like [`Analyzer::tokenize`], but stops as soon as `f` returns `Break`.
    fn try_tokenize(
        self,
        text: &str,
        f: &mut impl FnMut(&str) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        match self {
            Self::Trigram => {
                for gram in fixed_ngrams::<3>(text) {
                    f(gram)?;
                }
                ControlFlow::Continue(())
            }
            Self::Simple => {
                let normalized;
                let text = if text.is_ascii() || is_nfkc_quick(text.chars()) == IsNormalized::Yes {
                    text
                } else {
                    normalized = text.nfkc().collect::<String>();
                    normalized.as_str()
                };
                let mut ascii_buf = String::new();
                for piece in text.split(|c: char| !(c.is_alphanumeric() || is_combining_mark(c))) {
                    if piece.is_empty() {
                        continue;
                    }
                    if piece.is_ascii() {
                        // ASCII lowercasing preserves the byte length, so truncate first.
                        let piece = &piece[..piece.len().min(MAX_TOKEN_BYTES)];
                        if piece.bytes().any(|b| b.is_ascii_uppercase()) {
                            ascii_buf.clear();
                            ascii_buf.push_str(piece);
                            ascii_buf.make_ascii_lowercase();
                            f(&ascii_buf)?;
                        } else {
                            f(piece)?;
                        }
                    } else {
                        // Non-ASCII lowercasing can change the byte length (e.g. 'İ'), and
                        // `str::to_lowercase` handles context-sensitive cases such as final sigma.
                        let lower = piece.to_lowercase();
                        f(&lower[..lower.floor_char_boundary(MAX_TOKEN_BYTES)])?;
                    }
                }
                ControlFlow::Continue(())
            }
        }
    }
}

/// Yields overlapping slices of exactly `N` Unicode scalar values without normalizing the text.
fn fixed_ngrams<const N: usize>(text: &str) -> impl Iterator<Item = &str> {
    const { assert!(N > 0) };
    text.char_indices()
        .zip(text.char_indices().skip(N - 1))
        .map(|((start, _), (end, last))| &text[start..end + last.len_utf8()])
}

/// Calls `f` with every string value inside a JSONB value (nested objects and arrays, depth-first,
/// document order), until `f` returns `Break`. Object keys and non-string scalars are ignored.
fn try_for_each_jsonb_string(
    value: JsonbRef<'_>,
    f: &mut impl FnMut(&str) -> ControlFlow<()>,
) -> ControlFlow<()> {
    if let Ok(s) = value.as_str() {
        f(s)?;
    } else if value.is_array() {
        for elem in value.array_elements().unwrap() {
            try_for_each_jsonb_string(elem, f)?;
        }
    } else if value.is_object() {
        for (_key, v) in value.object_key_values().unwrap() {
            try_for_each_jsonb_string(v, f)?;
        }
    }
    ControlFlow::Continue(())
}

/// Tokenizes a document datum. Supports `ScalarRefImpl::Utf8` and `ScalarRefImpl::Jsonb` (all
/// string values). Panics on other types.
pub fn tokenize_document(analyzer: Analyzer, doc: ScalarRefImpl<'_>, mut f: impl FnMut(&str)) {
    let _ = try_tokenize_document(analyzer, doc, &mut |token| {
        f(token);
        ControlFlow::Continue(())
    });
}

fn try_tokenize_document(
    analyzer: Analyzer,
    doc: ScalarRefImpl<'_>,
    f: &mut impl FnMut(&str) -> ControlFlow<()>,
) -> ControlFlow<()> {
    match doc {
        ScalarRefImpl::Utf8(text) => analyzer.try_tokenize(text, f),
        ScalarRefImpl::Jsonb(jsonb) => {
            try_for_each_jsonb_string(jsonb, &mut |s| analyzer.try_tokenize(s, f))
        }
        other => panic!(
            "full-text document must be varchar or jsonb, got {}",
            other.get_ident()
        ),
    }
}

/// Serde of document keys in a full-text index: the stream key of the base relation, encoded in
/// ascending memcomparable order. It is part of the index format, shared by writers and readers.
pub fn document_key_serde(key_types: Vec<DataType>) -> OrderedRowSerde {
    let order_types = vec![OrderType::ascending(); key_types.len()];
    OrderedRowSerde::new(key_types, order_types)
}

/// Analyzes a phrase, preserving token order and repetitions.
pub fn analyze_phrase(analyzer: Analyzer, query: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    analyzer.tokenize(query, |token| tokens.push(token.to_owned()));
    tokens
}

/// Analyzes a keyword query into sorted, de-duplicated tokens. May return an empty Vec.
pub fn analyze_query(analyzer: Analyzer, query: &str) -> Vec<String> {
    let mut tokens = analyze_phrase(analyzer, query);
    tokens.sort_unstable();
    tokens.dedup();
    tokens
}

/// Whether the document contains every token in `query_tokens` (which must come from
/// `analyze_query`).
pub fn document_matches(
    analyzer: Analyzer,
    doc: ScalarRefImpl<'_>,
    query_tokens: &[String],
) -> bool {
    debug_assert!(
        query_tokens.is_sorted() && query_tokens.windows(2).all(|w| w[0] != w[1]),
        "query tokens must be sorted and de-duplicated"
    );
    if query_tokens.is_empty() {
        return true;
    }
    let mut found = vec![false; query_tokens.len()];
    let mut remaining = query_tokens.len();
    let _ = try_tokenize_document(analyzer, doc, &mut |token| {
        if let Ok(idx) = query_tokens.binary_search_by(|t| t.as_str().cmp(token))
            && !found[idx]
        {
            found[idx] = true;
            remaining -= 1;
            if remaining == 0 {
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(())
    });
    remaining == 0
}

/// Whether the analyzed document contains the whole phrase at consecutive token positions.
/// For JSONB the token stream is the same flattened string-value stream as for keyword matching.
pub fn document_phrase_matches(
    analyzer: Analyzer,
    doc: ScalarRefImpl<'_>,
    tokens: &[String],
) -> bool {
    if tokens.is_empty() {
        return false;
    }
    // Remember the longest proper prefix that is also a suffix, so that a mismatch
    // does not skip overlapping starts or require buffering the document's tokens.
    let mut prefix = vec![0; tokens.len()];
    for i in 1..tokens.len() {
        let mut n = prefix[i - 1];
        while n > 0 && tokens[i] != tokens[n] {
            n = prefix[n - 1];
        }
        prefix[i] = n + usize::from(tokens[i] == tokens[n]);
    }

    let mut n = 0;
    try_tokenize_document(analyzer, doc, &mut |token| {
        while n > 0 && token != tokens[n] {
            n = prefix[n - 1];
        }
        n += usize::from(token == tokens[n]);
        if n == tokens.len() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_break()
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::*;
    use crate::types::{JsonbVal, Scalar};

    fn tokens(text: &str) -> Vec<String> {
        let mut out = Vec::new();
        Analyzer::Simple.tokenize(text, |t| out.push(t.to_owned()));
        out
    }

    fn jsonb_strings(json: &str) -> Vec<String> {
        let value = JsonbVal::from_str(json).unwrap();
        let mut out = Vec::new();
        let _ = try_for_each_jsonb_string(value.as_scalar_ref(), &mut |s| {
            out.push(s.to_owned());
            ControlFlow::Continue(())
        });
        out
    }

    fn text_matches(doc: &str, query: &str) -> bool {
        let query_tokens = analyze_query(Analyzer::Simple, query);
        document_matches(Analyzer::Simple, ScalarRefImpl::Utf8(doc), &query_tokens)
    }

    #[test]
    fn test_analyzer_names() {
        assert_eq!(Analyzer::from_name("simple"), Some(Analyzer::Simple));
        assert_eq!(
            Analyzer::from_name(DEFAULT_ANALYZER),
            Some(Analyzer::Simple)
        );
        assert_eq!(Analyzer::from_name("Simple"), None);
        assert_eq!(Analyzer::from_name("english"), None);
        assert_eq!(Analyzer::from_name(""), None);
        assert_eq!(Analyzer::Simple.name(), "simple");
        assert_eq!(Analyzer::from_name("trigram"), Some(Analyzer::Trigram));
        assert_eq!(Analyzer::Trigram.name(), "trigram");
        assert_eq!(Analyzer::from_name("ngram"), None);
        assert_eq!(Analyzer::from_name("edge_ngram"), None);
    }

    #[test]
    fn test_fixed_ngrams() {
        let text = "Aé中🙂";
        assert_eq!(
            fixed_ngrams::<1>(text).collect::<Vec<_>>(),
            ["A", "é", "中", "🙂"]
        );
        assert_eq!(
            fixed_ngrams::<2>(text).collect::<Vec<_>>(),
            ["Aé", "é中", "中🙂"]
        );
        assert_eq!(fixed_ngrams::<4>(text).collect::<Vec<_>>(), [text]);
        assert!(fixed_ngrams::<4>("Aé中").next().is_none());
        assert!(fixed_ngrams::<1>("").next().is_none());
    }

    #[test]
    fn test_trigram_preset() {
        let analyzer = Analyzer::Trigram;
        assert_eq!(
            analyze_phrase(analyzer, "Ａe\u{301}🙂"),
            ["Ａe\u{301}", "e\u{301}🙂"]
        );
        assert_eq!(analyze_phrase(analyzer, "aaaa"), ["aaa", "aaa"]);
        assert!(analyze_phrase(analyzer, "é🙂").is_empty());

        let result = analyzer.try_tokenize("abcd", &mut |gram| {
            assert_eq!(gram, "abc");
            ControlFlow::Break(())
        });
        assert!(result.is_break());
    }

    #[test]
    fn test_tokenize_punctuation() {
        assert_eq!(
            tokens("error: db.conn-timeout (code=42)!"),
            ["error", "db", "conn", "timeout", "code", "42"]
        );
        assert_eq!(
            tokens("snake_case/path\\to\tx\ny"),
            ["snake", "case", "path", "to", "x", "y"]
        );
        assert_eq!(tokens("--..!!"), Vec::<String>::new());
    }

    #[test]
    fn test_tokenize_numbers() {
        assert_eq!(tokens("HTTP 503 v2 1.5"), ["http", "503", "v2", "1", "5"]);
    }

    #[test]
    fn test_tokenize_unicode_letters() {
        assert_eq!(tokens("Café Ÿes naïve"), ["café", "ÿes", "naïve"]);
        assert_eq!(tokens("ΣΟΦΙΑ, Straße"), ["σοφια", "straße"]);
        // Lowercasing follows `str::to_lowercase`, including the final sigma rule.
        assert_eq!(tokens("ΟΔΟΣ"), ["οδος"]);
    }

    #[test]
    fn test_tokenize_cjk_single_token_per_run() {
        // Known limitation: CJK ideographs are alphanumeric, so a run of CJK text without
        // separators forms a single token and can only be matched as a whole.
        assert_eq!(tokens("数据库连接超时"), ["数据库连接超时"]);
        assert_eq!(tokens("数据库 连接，超时"), ["数据库", "连接", "超时"]);
        assert!(!text_matches("数据库连接超时", "超时"));
        assert!(text_matches("数据库 连接 超时", "超时"));
    }

    #[test]
    fn test_tokenize_unicode_normalization() {
        // Decomposed (NFD) and precomposed (NFC) forms produce the same token.
        assert_eq!(tokens("Cafe\u{301}"), ["café"]);
        assert!(text_matches("cafe\u{301}", "café"));
        assert!(text_matches("café", "CAFE\u{301}"));
        // Compatibility forms are folded: fullwidth letters, digits and spaces, and ligatures.
        assert_eq!(
            tokens("\u{ff25}\u{ff32}\u{ff32}\u{ff2f}\u{ff32}\u{3000}\u{ff15}\u{ff10}\u{ff13}"),
            ["error", "503"]
        );
        assert!(text_matches("\u{fb01}le not found", "FILE"));
        // Combining marks that normalization keeps (here the Devanagari virama) do not split words.
        let hindi = "\u{939}\u{93f}\u{928}\u{94d}\u{926}\u{940}";
        let language = "\u{92d}\u{93e}\u{937}\u{93e}";
        assert_eq!(tokens(&format!("{hindi} {language}")), [hindi, language]);
        // 'İ' lowercases to 'i' followed by a combining dot, which stays in the token, matching
        // text that is already written that way.
        assert_eq!(tokens("\u{130}stanbul"), ["i\u{307}stanbul"]);
        assert!(text_matches("i\u{307}stanbul", "\u{130}STANBUL"));
    }

    #[test]
    fn test_tokenize_long_token_truncate() {
        let max = "a".repeat(MAX_TOKEN_BYTES);
        let too_long = "b".repeat(MAX_TOKEN_BYTES + 10);
        let truncated = "b".repeat(MAX_TOKEN_BYTES);
        assert_eq!(
            tokens(&format!("x {max} {too_long} y")),
            ["x", max.as_str(), truncated.as_str(), "y"]
        );
        // ASCII tokens are truncated, then lowercased.
        assert_eq!(tokens(&"A".repeat(MAX_TOKEN_BYTES + 1)), [max.as_str()]);
        // 'é' is 2 bytes and the limit is odd, so the cut falls back to a char boundary.
        let e = "é".repeat(MAX_TOKEN_BYTES);
        assert_eq!(tokens(&e), ["é".repeat(MAX_TOKEN_BYTES / 2)]);
        // The limit applies after lowercasing: 'İ' (2 bytes) lowercases to "i̇" (3 bytes: 'i' and
        // a 2-byte combining dot), so a token that fits before lowercasing is truncated after it.
        let dotted = "İ".repeat(MAX_TOKEN_BYTES / 2);
        assert!(dotted.len() <= MAX_TOKEN_BYTES);
        let lowered = tokens(&dotted);
        assert_eq!(lowered.len(), 1);
        assert_eq!(lowered[0].len(), MAX_TOKEN_BYTES);
        assert_eq!(
            lowered[0],
            format!("{}i", "i\u{307}".repeat(MAX_TOKEN_BYTES / 3))
        );
        // A long word in a query matches the same word in a document, and does not widen the
        // query to its other tokens.
        let hash = "0123456789abcdef".repeat(200);
        assert!(text_matches(
            &format!("trace {hash}"),
            &format!("trace {hash}")
        ));
        assert!(text_matches(&format!("trace {hash}"), &hash));
        assert!(!text_matches("trace only", &format!("trace {hash}")));
    }

    #[test]
    fn test_jsonb_strings() {
        assert_eq!(jsonb_strings(r#""just a string""#), ["just a string"]);
        assert_eq!(
            jsonb_strings(r#"[1, true, null, 2.5, "a", ["b", {"k": "c"}]]"#),
            ["a", "b", "c"]
        );
        assert_eq!(
            jsonb_strings(
                r#"{"error": {"message": "Database timeout", "code": 504},
                    "spans": [{"name": "query", "ok": false}, "retry"],
                    "keyonly": null}"#
            ),
            ["Database timeout", "query", "retry"]
        );
        assert_eq!(jsonb_strings("123"), Vec::<String>::new());
        assert_eq!(jsonb_strings("{}"), Vec::<String>::new());
    }

    #[test]
    fn test_analyze_query() {
        assert_eq!(
            analyze_query(Analyzer::Simple, "Timeout database TIMEOUT, db"),
            ["database", "db", "timeout"]
        );
        assert!(analyze_query(Analyzer::Simple, " ,.;! ").is_empty());
        assert!(analyze_query(Analyzer::Simple, "").is_empty());
    }

    #[test]
    fn test_document_matches_and_semantics() {
        assert!(text_matches(
            "Database connection timeout",
            "database timeout"
        ));
        assert!(text_matches(
            "Request timeout while connecting to database",
            "database timeout"
        ));
        assert!(!text_matches(
            "Database query completed",
            "database timeout"
        ));
        assert!(!text_matches("databases timed out", "database timeout"));
        // Token match, not substring match.
        assert!(!text_matches("runtime error", "timeout"));
        assert!(!text_matches("runtime error", "time"));
        // Duplicated query tokens do not require duplicated document tokens.
        assert!(text_matches("timeout", "timeout TIMEOUT timeout"));
        // An empty query token list trivially matches.
        assert!(document_matches(
            Analyzer::Simple,
            ScalarRefImpl::Utf8("x"),
            &[]
        ));
        assert!(!text_matches("", "x"));
    }
}
