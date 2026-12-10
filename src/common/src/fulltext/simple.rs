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

mod casefold;

use std::ops::ControlFlow;

use unicode_normalization::{IsNormalized, UnicodeNormalization, is_nfc_quick, is_nfkc_quick};
use unicode_properties::GeneralCategoryGroup::{Letter, Mark, Number};
use unicode_properties::UnicodeGeneralCategory;
use unicode_script::{Script, UnicodeScript};
use unicode_segmentation::UnicodeSegmentation;

use super::MAX_TOKEN_BYTES;

// Keep all semantic data on the same Unicode release, independently of the Rust toolchain.
const _: () = {
    assert!(matches!(unicode_normalization::UNICODE_VERSION, (17, 0, 0)));
    assert!(matches!(unicode_properties::UNICODE_VERSION, (17, 0, 0)));
    assert!(matches!(unicode_script::UNICODE_VERSION, (17, 0, 0)));
    assert!(matches!(unicode_segmentation::UNICODE_VERSION, (17, 0, 0)));
    assert!(matches!(casefold::UNICODE_VERSION, (17, 0, 0)));
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Mode {
    Document,
    Query,
}

/// Emits a locale-independent folded term, capped after folding and composition. The input
/// is a slice of NFKC text, so only terms changed by folding may need to be composed again.
fn emit_folded(
    term: &str,
    folded: &mut String,
    composed: &mut String,
    emit: &mut impl FnMut(&str) -> ControlFlow<()>,
) -> ControlFlow<()> {
    if term.is_ascii() {
        let term = &term[..term.len().min(MAX_TOKEN_BYTES)];
        if term.bytes().any(|c| c.is_ascii_uppercase()) {
            folded.clear();
            folded.push_str(term);
            folded.make_ascii_lowercase();
            return emit(folded);
        }
        return emit(term);
    }

    folded.clear();
    let mut copied = 0;
    for (offset, c) in term.char_indices() {
        if c.is_ascii_uppercase() {
            folded.push_str(&term[copied..offset]);
            folded.push(c.to_ascii_lowercase());
        } else if let Some(replacement) = match c {
            '’' => Some("'"),
            c if c.is_ascii() => None,
            c => casefold::MAPPINGS
                .binary_search_by_key(&c, |&(source, _)| source)
                .ok()
                .map(|i| casefold::MAPPINGS[i].1),
        } {
            folded.push_str(&term[copied..offset]);
            folded.push_str(replacement);
        } else {
            continue;
        }
        copied = offset + c.len_utf8();
    }
    let term = if copied == 0 {
        term
    } else {
        folded.push_str(&term[copied..]);
        if is_nfc_quick(folded.chars()) == IsNormalized::Yes {
            folded.as_str()
        } else {
            composed.clear();
            composed.extend(folded.nfc());
            composed.as_str()
        }
    };
    emit(&term[..term.floor_char_boundary(MAX_TOKEN_BYTES)])
}

/// Uses grapheme clusters so marks and variation selectors stay attached to their base.
/// Only letters and numbers can start a CJK cluster. For example, `ー` is a Kana letter
/// with script extensions, while `。` is punctuation and must break the run.
fn is_cjk(grapheme: &str) -> bool {
    let c = grapheme.chars().next().unwrap();
    if c.is_ascii() || !matches!(c.general_category_group(), Letter | Number) {
        return false;
    }
    let extension = c.script_extension();
    !extension.is_common()
        && !extension.is_inherited()
        && [
            Script::Han,
            Script::Hiragana,
            Script::Katakana,
            Script::Hangul,
        ]
        .into_iter()
        .any(|script| extension.contains_script(script))
}

fn dot_between_letters(word: &str, offset: usize) -> bool {
    let mut left = word[..offset].chars().rev();
    let mut right = word[offset + 1..].chars();
    let letter = |c: char| c.general_category_group() == Letter;
    left.find(|c| c.general_category_group() != Mark)
        .is_some_and(letter)
        && right
            .find(|c| c.general_category_group() != Mark)
            .is_some_and(letter)
}

fn emit_word(
    word: &str,
    mode: Mode,
    emit: &mut impl FnMut(&str) -> ControlFlow<()>,
) -> ControlFlow<()> {
    let bytes = word.as_bytes();
    let identifier = bytes.iter().all(u8::is_ascii_alphanumeric);
    if word.is_empty()
        || (!identifier
            && !word.chars().any(|c| {
                if c.is_ascii() {
                    c.is_ascii_alphanumeric()
                } else {
                    matches!(c.general_category_group(), Letter | Number)
                }
            }))
    {
        return ControlFlow::Continue(());
    }

    emit(word)?;
    if mode == Mode::Document && identifier {
        // Keep the whole word for case-insensitive lookup. The extra terms allow parts of
        // identifiers to match prose queries without weakening a whole-identifier query.
        let mut start = 0;
        for i in 1..bytes.len() {
            if bytes[i].is_ascii_uppercase()
                && (bytes[i - 1].is_ascii_lowercase()
                    || (bytes[i - 1].is_ascii_uppercase()
                        && bytes.get(i + 1).is_some_and(u8::is_ascii_lowercase)))
            {
                emit(&word[start..i])?;
                start = i;
            }
        }
        if start != 0 {
            emit(&word[start..])?;
        }
    }
    ControlFlow::Continue(())
}

fn emit_words(
    text: &str,
    mode: Mode,
    emit: &mut impl FnMut(&str) -> ControlFlow<()>,
) -> ControlFlow<()> {
    // Don't use unicode_words(): its word filter may delegate to the standard library.
    for word in text.split_word_bounds() {
        let mut start = 0;
        for (offset, delimiter) in word.match_indices(['_', '.']) {
            if delimiter == "_" || dot_between_letters(word, offset) {
                emit_word(&word[start..offset], mode, emit)?;
                start = offset + 1;
            }
        }
        emit_word(&word[start..], mode, emit)?;
    }
    ControlFlow::Continue(())
}

pub(super) fn tokenize(
    text: &str,
    mode: Mode,
    emit: &mut impl FnMut(&str) -> ControlFlow<()>,
) -> ControlFlow<()> {
    let mut folded = String::new();
    let mut composed = String::new();
    let mut emit = |term: &str| emit_folded(term, &mut folded, &mut composed, emit);
    if text.is_ascii() {
        return emit_words(text, mode, &mut emit);
    }

    let normalized;
    let text = if is_nfkc_quick(text.chars()) == IsNormalized::Yes {
        text
    } else {
        normalized = text.nfkc().collect::<String>();
        normalized.as_str()
    };

    // A CJK run can span multiple UAX #29 words (Han) or end inside one (Hangul + Latin).
    // Emit its grams before passing the intervening non-CJK text through word segmentation.
    let mut word_start = 0;
    let mut cjk = None;
    for (offset, grapheme) in text.grapheme_indices(true) {
        if is_cjk(grapheme) {
            let first = cjk.is_none();
            if let Some((prev, _)) = cjk.replace((offset, first)) {
                emit(&text[prev..offset + grapheme.len()])?;
            } else {
                emit_words(&text[word_start..offset], mode, &mut emit)?;
            }
            if mode == Mode::Document {
                emit(grapheme)?;
            }
        } else if let Some((prev, singleton)) = cjk.take() {
            if mode == Mode::Query && singleton {
                emit(&text[prev..offset])?;
            }
            word_start = offset;
        }
    }
    if let Some((prev, singleton)) = cjk {
        if mode == Mode::Query && singleton {
            emit(&text[prev..])?;
        }
    } else {
        emit_words(&text[word_start..], mode, &mut emit)?;
    }
    ControlFlow::Continue(())
}
