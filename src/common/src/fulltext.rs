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
//!
//! The behavior of an analyzer is part of the on-disk index format: an index can only be
//! searched with exactly the same tokenization.
//!
//! The MVP ships only unversioned built-in analyzers. For future SQL versioning, an omitted
//! analyzer should keep its established default semantics across upgrades; an explicit name
//! should pin a version (for example, `simple@1`), not resolve to the latest version. Persist the
//! resolved name and version with the index and use that pair for writes and recovery.
//! A query may use the index only when its analyzer matches that pair. Otherwise, evaluate
//! the predicate without the index using the requested analyzer. An unsupported version
//! should be an error, not a fallback to a different version. Retiring an old version
//! requires an explicit migration and index rebuild.
//!
//! SQL-defined pipelines that combine built-in tokenizers, stopword filters, and stemmers
//! are out of scope for the MVP. When adding them, consider a separate text-analysis crate
//! with a Rust component registry and semantic versions for components whose behavior
//! affects index terms, including changes to Unicode data.

mod simple;

use std::ops::ControlFlow;

use self::simple::Mode;
use crate::types::{DataType, JsonbRef, ScalarRefImpl};
use crate::util::row_serde::OrderedRowSerde;
use crate::util::sort_util::OrderType;

pub const DEFAULT_ANALYZER: &str = "simple";

/// Tokens longer than this many bytes are truncated to it, at a char boundary.
///
/// The limit is the maximum word length of PostgreSQL text search. PostgreSQL ignores longer
/// words, but truncating them keeps documents with long words (e.g. hashes) searchable,
/// and keeps such words in a query from being silently dropped.
pub const MAX_TOKEN_BYTES: usize = 2047;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Analyzer {
    /// Unicode word boundaries with identifier splitting and CJK bigrams. Uses NFKC and
    /// full, locale-independent case folding from a fixed Unicode version.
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

    /// Calls `f` with the position and text of each term, until it returns `Break`. Positions
    /// count up from `position` without gaps, which is left at the next free one.
    fn try_tokenize(
        self,
        text: &str,
        mode: Mode,
        position: &mut usize,
        f: &mut impl FnMut(usize, &str) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        match self {
            Self::Simple => simple::tokenize(text, mode, position, f),
            Self::Trigram => {
                for gram in fixed_ngrams::<3>(text) {
                    f(*position, gram)?;
                    *position += 1;
                }
                ControlFlow::Continue(())
            }
        }
    }
}

/// Yields overlapping slices of exactly `N` Unicode scalar values without normalizing the text.
fn fixed_ngrams<const N: usize>(text: &str) -> impl Iterator<Item = &str> {
    const { assert!(N > 0) };
    let mut ends = text.char_indices().skip(N - 1);
    text.char_indices().map_while(move |(start, _)| {
        let (end, last) = ends.next()?;
        Some(&text[start..end + last.len_utf8()])
    })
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

/// Calls `f` with the position and text of each token of a document datum. Supports
/// `ScalarRefImpl::Utf8` and `ScalarRefImpl::Jsonb` (all string values). Panics on other types.
///
/// Positions start at 0 and increase without gaps. Tokens at the same position are alternatives
/// for a phrase, e.g. an identifier and its parts.
pub fn tokenize_document(
    analyzer: Analyzer,
    doc: ScalarRefImpl<'_>,
    mut f: impl FnMut(usize, &str),
) {
    let _ = try_tokenize_document(analyzer, doc, &mut |position, token| {
        f(position, token);
        ControlFlow::Continue(())
    });
}

fn try_tokenize_document(
    analyzer: Analyzer,
    doc: ScalarRefImpl<'_>,
    f: &mut impl FnMut(usize, &str) -> ControlFlow<()>,
) -> ControlFlow<()> {
    let mut position = 0;
    let mut tokenize = |text: &str| analyzer.try_tokenize(text, Mode::Document, &mut position, f);
    match doc {
        ScalarRefImpl::Utf8(text) => tokenize(text),
        ScalarRefImpl::Jsonb(jsonb) => try_for_each_jsonb_string(jsonb, &mut tokenize),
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

fn collect_tokens(analyzer: Analyzer, query: &str, mode: Mode) -> Vec<String> {
    let mut tokens = Vec::new();
    let _ = analyzer.try_tokenize(query, mode, &mut 0, &mut |_, token| {
        tokens.push(token.to_owned());
        ControlFlow::Continue(())
    });
    tokens
}

/// Analyzes a phrase into one token per position, preserving order and repetitions.
pub fn analyze_phrase(analyzer: Analyzer, query: &str) -> Vec<String> {
    collect_tokens(analyzer, query, Mode::Phrase)
}

/// Analyzes a keyword query into sorted, de-duplicated tokens. May return an empty Vec.
pub fn analyze_query(analyzer: Analyzer, query: &str) -> Vec<String> {
    let mut tokens = collect_tokens(analyzer, query, Mode::Query);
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
    let _ = try_tokenize_document(analyzer, doc, &mut |_, token| {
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

/// Whether the analyzed document contains the whole phrase, i.e. the tokens returned by
/// `analyze_phrase`, at consecutive positions. For JSONB the token stream is the same flattened
/// string-value stream as for keyword matching.
pub fn document_phrase_matches(
    analyzer: Analyzer,
    doc: ScalarRefImpl<'_>,
    tokens: &[String],
) -> bool {
    if tokens.is_empty() {
        return false;
    }
    // `matched[i]` tells whether the first `i + 1` tokens match, ending at the position.
    let mut matched = vec![false; tokens.len()];
    let mut matched_before = vec![false; tokens.len()];
    let mut current_position = 0;
    try_tokenize_document(analyzer, doc, &mut |position, token| {
        if position != current_position {
            debug_assert_eq!(position, current_position + 1);
            current_position = position;
            std::mem::swap(&mut matched, &mut matched_before);
            matched.fill(false);
        }
        for i in 0..tokens.len() {
            if (i == 0 || matched_before[i - 1]) && tokens[i] == token {
                matched[i] = true;
            }
        }
        if matched[tokens.len() - 1] {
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
        tokenize_document(Analyzer::Simple, ScalarRefImpl::Utf8(text), |_, token| {
            out.push(token.to_owned());
        });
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

    fn jsonb_tokens(json: &str) -> Vec<String> {
        let value = JsonbVal::from_str(json).unwrap();
        let mut out = Vec::new();
        tokenize_document(
            Analyzer::Simple,
            ScalarRefImpl::Jsonb(value.as_scalar_ref()),
            |_, t| out.push(t.to_owned()),
        );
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

        let result = analyzer.try_tokenize("abcd", Mode::Document, &mut 0, &mut |_, gram| {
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
        assert_eq!(tokens("don't don’t"), ["don't", "don't"]);
        assert!(tokens("--..!!👩‍💻").is_empty());
    }

    #[test]
    fn test_identifier_term_roles() {
        assert_eq!(
            tokens("HTTPServer connectionTimeout"),
            [
                "httpserver",
                "http",
                "server",
                "connectiontimeout",
                "connection",
                "timeout"
            ]
        );
        assert_eq!(
            analyze_query(Analyzer::Simple, "HTTPServer connectionTimeout"),
            ["connectiontimeout", "httpserver"]
        );
        assert!(text_matches("HTTPServer", "httpserver"));
        assert!(text_matches("httpserver", "HttpServer"));
        assert!(text_matches("HTTPServer", "server"));
        assert!(text_matches("snake_case HTTPServer", "case http server"));
        assert!(!text_matches("HTTP server", "HTTPServer"));
    }

    #[test]
    fn test_tokenize_numbers() {
        assert_eq!(
            tokens("HTTP 503 v2 29.3 ERROR503"),
            ["http", "503", "v2", "29.3", "error503"]
        );
    }

    #[test]
    fn test_tokenize_unicode_letters() {
        assert_eq!(tokens("Café Ÿes naïve"), ["café", "ÿes", "naïve"]);
        assert_eq!(tokens("ΣΟΦΙΑ, Straße"), ["σοφια", "strasse"]);
        assert!(text_matches("Straße", "STRASSE"));
        assert_eq!(tokens("ΟΔΟΣ οδος"), ["οδοσ", "οδοσ"]);
        // Full folding may decompose letters, so the result is composed again.
        assert_eq!(tokens("ǰ"), ["ǰ"]);
    }

    #[test]
    fn test_cjk_term_roles() {
        assert_eq!(tokens("数据库"), ["数", "数据", "据", "据库", "库"]);
        assert_eq!(analyze_query(Analyzer::Simple, "数据库"), ["据库", "数据"]);
        assert_eq!(analyze_query(Analyzer::Simple, "库"), ["库"]);
        assert_eq!(
            tokens("数据库 连接。超时"),
            [
                "数", "数据", "据", "据库", "库", "连", "连接", "接", "超", "超时", "时",
            ]
        );
        assert!(text_matches("数据库连接超时", "超时 库"));
        assert!(!text_matches("数据库 连接。超时", "库连"));
        assert!(!text_matches("数据库 连接。超时", "接超"));
        // Keyword matching intersects postings, rather than requiring a phrase.
        assert!(text_matches("据库，数据", "数据库"));
    }

    #[test]
    fn test_cjk_scripts_and_graphemes() {
        assert_eq!(
            tokens("東京タワー"),
            ["東", "東京", "京", "京タ", "タ", "タワ", "ワ", "ワー", "ー",]
        );
        assert_eq!(tokens("한국abc"), ["한", "한국", "국", "abc"]);
        assert!(text_matches("한국abc", "국 abc"));
        assert!(text_matches("カ\u{3099}ラス", "ガラ"));
        assert!(text_matches("二〇二六年", "〇二"));
        let variant = "禰\u{E0100}";
        assert_eq!(
            tokens(&format!("{variant}豆")),
            [variant, "禰\u{E0100}豆", "豆"]
        );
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
        // 'İ' folds to 'i' followed by a combining dot, which stays in the token, matching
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
        // The limit applies after folding: 'İ' (2 bytes) folds to "i̇" (3 bytes: 'i' and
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
    fn test_jsonb_cjk_does_not_join_strings() {
        let json = r#"{"a":"数据库","b":["连接","超时"]}"#;
        let indexed_terms = jsonb_tokens(json);
        let value = JsonbVal::from_str(json).unwrap();
        let doc = ScalarRefImpl::Jsonb(value.as_scalar_ref());
        for (query, expected) in [("据库 超时", true), ("库连", false), ("接超", false)] {
            let query = analyze_query(Analyzer::Simple, query);
            assert_eq!(document_matches(Analyzer::Simple, doc, &query), expected);
            assert_eq!(
                query.iter().all(|term| indexed_terms.contains(term)),
                expected
            );
        }
    }

    #[test]
    fn test_phrase_positions() {
        let mut positions = Vec::new();
        tokenize_document(
            Analyzer::Simple,
            ScalarRefImpl::Utf8("a HTTPServer, 数据库v2"),
            |position, token| positions.push((position, token.to_owned())),
        );
        let positions: Vec<_> = positions.iter().map(|(p, t)| (*p, t.as_str())).collect();
        assert_eq!(
            positions,
            [
                (0, "a"),
                (1, "httpserver"),
                (1, "http"),
                (1, "server"),
                (2, "数"),
                (2, "数据"),
                (3, "据"),
                (3, "据库"),
                (4, "库"),
                (5, "v2"),
            ]
        );
        // A keyword query needs fewer terms than a phrase, which needs one per position.
        assert_eq!(analyze_query(Analyzer::Simple, "数据库"), ["据库", "数据"]);
        assert_eq!(
            analyze_phrase(Analyzer::Simple, "数据库v2"),
            ["数据", "据库", "库", "v2"]
        );
    }

    #[test]
    fn test_document_phrase_matches() {
        let matches = |doc: ScalarRefImpl<'_>, phrase: &str| {
            let tokens = analyze_phrase(Analyzer::Simple, phrase);
            document_phrase_matches(Analyzer::Simple, doc, &tokens)
        };
        for (doc, phrase, expected) in [
            ("a a a b", "a a b", true),
            ("a a c b", "a a b", false),
            ("b a", "a b", false),
            // Either form of an identifier takes one position.
            ("GET HTTPServer error", "get httpserver error", true),
            ("GET HTTPServer error", "get server error", true),
            ("GET HTTPServer error", "get error", false),
            ("snake_case error", "case error", true),
            ("连接数据库超时 503", "数据库", true),
            ("连接数据库超时 503", "数据库超时 503", true),
            ("连接数据库超时 503", "库", true),
            ("连接数据库超时 503", "连接 数据库", true),
            ("连接数据库超时 503", "数据超时", false),
            ("连接数据库超时 503", "数据库 503", false),
            ("数据 库", "数据库", false),
            ("a", ",", false),
        ] {
            assert_eq!(
                matches(ScalarRefImpl::Utf8(doc), phrase),
                expected,
                "{doc:?} {phrase:?}"
            );
        }

        let value = JsonbVal::from_str(r#"{"a": "retry budget", "b": ["is", 1, "low"]}"#).unwrap();
        let doc = ScalarRefImpl::Jsonb(value.as_scalar_ref());
        assert!(matches(doc, "budget is low"));
        assert!(!matches(doc, "retry is low"));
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
