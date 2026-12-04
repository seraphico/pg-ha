//! Parsing and rendering of `synchronous_standby_names` values for the
//! quorum executor. Pure: no I/O, nothing here is wired yet.
//!
//! `SHOW synchronous_standby_names` returns the text exactly as it was
//! written (verified on PostgreSQL 16, 17, 18 and 19rc1): any keyword case, a
//! missing keyword, optional spaces anywhere, quoted or unquoted names,
//! doubled double quotes, leading and trailing whitespace are all kept. So
//! there is no canonical form on the PostgreSQL side. This module provides
//!
//! * [`parse_sync_value`]: read any value PostgreSQL accepts into a
//!   [`SyncValueShape`];
//! * [`classify_sync_value`]: what the executor should believe about it;
//! * [`render_quorum_value`]: the one canonical text pg-ha itself writes.
//!
//! A value is *ours* only when `trim(value) == render_quorum_value(..)`.
//!
//! # Grammar read (PostgreSQL `syncrep_gram.y`)
//!
//! ```text
//! value  := ""                                  asynchronous
//!         | list                                bare list  => FIRST 1 (list)
//!         | NUM "(" list ")"                    bare       => FIRST NUM (list)
//!         | (ANY | FIRST) NUM "(" list ")"
//! list   := name ("," name)*
//! name   := unquoted identifier | NUM | "*" | "quoted ""identifier"""
//! ```
//!
//! Keywords are matched case-insensitively and are never names unless quoted.
//! An unquoted name is `[A-Za-z_\x80-]` followed by letters, digits, `_`,
//! `$` or non-ASCII characters (`node-1` is a syntax error, as in PostgreSQL).
//! Whitespace is space, tab, newline, carriage return and form feed, as in the
//! PostgreSQL scanner (not Unicode whitespace). Anything else is a
//! [`ParseError`]: the executor must then leave the value alone (fail closed).
//!
//! # Name matching
//!
//! PostgreSQL matches `application_name` against the listed names
//! case-insensitively (probe P6). Names are kept as written in
//! [`SyncValueShape::names`] and compared through
//! [`SyncValueShape::names_folded`] (ASCII lowercase, like
//! `crate::quorum::Names`).
//!
//! # Facts the executor must not forget (probe P7)
//!
//! PostgreSQL ACCEPTS `ANY 3 ("s1","s2")` silently and then blocks every
//! commit, so [`SyncValueClass::Blocking`] exists. A wildcard `*` (also the
//! quoted `"*"`, which PostgreSQL treats the same) lets ANY connected standby
//! count, so the listed names are not the set of possible acknowledgers: such
//! a value never counts as blocking on its length and the quorum safety
//! argument (SI-1, `crate::quorum`) cannot be applied to it.

use std::fmt;

use crate::quorum::{Names, QuorumTarget};
use crate::sync::{STRICT_NO_ELIGIBLE_PLACEHOLDER, quote_ident};

/// The keyword of a value as written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SyncKeyword {
    /// `FIRST n (..)` (any case).
    First,
    /// `ANY n (..)` (any case).
    Any,
    /// No keyword: `n (..)`, `a,b` or `*`. Means the same as `FIRST` (priority).
    Bare,
}

/// A parsed `synchronous_standby_names` value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncValueShape {
    pub keyword: SyncKeyword,
    /// The number: as written, `1` for a bare list without a number, `0` for
    /// the empty (asynchronous) value. May be `0` or larger than the number of
    /// names when the value was written behind PostgreSQL's back or accepted
    /// by it silently; see [`SyncValueClass::Blocking`].
    pub n: usize,
    /// Names as written (unquoted, doubled quotes undone), in order, with
    /// duplicates.
    pub names: Vec<String>,
    /// The value is (equivalent to) the strict "nobody eligible" placeholder
    /// [`STRICT_NO_ELIGIBLE_PLACEHOLDER`]: it blocks every commit on purpose and
    /// must not be rewritten as the empty (asynchronous) value.
    pub strict_hold: bool,
}

/// What a shape contributes to deciding "has anything changed since the mark".
/// `FIRST` and the bare form are the same semantics and share a key.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ShapeKey {
    /// `true` for `ANY`, `false` for `FIRST`, bare and empty.
    pub quorum: bool,
    pub n: usize,
    /// Case-folded, deduplicated names.
    pub names: Names,
}

/// What the executor should believe about an observed value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncValueClass {
    /// Exactly what [`render_quorum_value`] emits for some non-empty target
    /// (after trimming): `ANY n ("a","b")`, lowercase names, sorted, distinct.
    Ours,
    /// Parses and does not block by itself, but is not our canonical text
    /// (other case, spacing, `FIRST`, bare, wildcard, unsorted, duplicates).
    ForeignValid,
    /// Parses, but no commit can ever be acknowledged: `n` larger than the
    /// number of distinct names (no wildcard), `n = 0` with names, or the
    /// strict placeholder.
    Blocking,
    /// The empty string: asynchronous, no standby.
    Empty,
    /// Not a value this module can read.
    Unparseable,
}

/// Why a value could not be parsed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    UnexpectedChar(char),
    UnterminatedQuote,
    EmptyName,
    NumberTooLarge,
    Syntax(&'static str),
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParseError::UnexpectedChar(c) => write!(f, "unexpected character {c:?}"),
            ParseError::UnterminatedQuote => write!(f, "unterminated quoted name"),
            ParseError::EmptyName => write!(f, "empty quoted name"),
            ParseError::NumberTooLarge => write!(f, "number too large"),
            ParseError::Syntax(what) => write!(f, "syntax error: {what}"),
        }
    }
}

impl std::error::Error for ParseError {}

/// Why a target cannot be rendered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RenderError {
    /// Voters exist but `n < 1`.
    NTooSmall { n: usize },
    /// `n` is larger than the number of distinct names: PostgreSQL would accept
    /// it and then block every commit (probe P7).
    NTooLarge { n: usize, names: usize },
    /// No voters but `n != 0`.
    NWithoutVoters { n: usize },
    /// A voter name is empty.
    EmptyName,
    /// A voter is named `*`: PostgreSQL reads it as "any standby", also when
    /// quoted.
    WildcardName,
}

impl fmt::Display for RenderError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RenderError::NTooSmall { n } => write!(f, "refusing to render n = {n} (< 1)"),
            RenderError::NTooLarge { n, names } => write!(
                f,
                "refusing to render n = {n} for {names} name(s): every commit would block"
            ),
            RenderError::NWithoutVoters { n } => {
                write!(f, "refusing to render n = {n} with no voters")
            }
            RenderError::EmptyName => write!(f, "refusing to render an empty name"),
            RenderError::WildcardName => {
                write!(
                    f,
                    "refusing to render a name `*` (PostgreSQL reads it as a wildcard)"
                )
            }
        }
    }
}

impl std::error::Error for RenderError {}

impl SyncValueShape {
    /// Names compared the way PostgreSQL compares them: ASCII case-insensitive.
    pub fn names_folded(&self) -> Names {
        self.names.iter().map(|n| n.to_ascii_lowercase()).collect()
    }

    /// Does the value contain the wildcard `*` (quoted or not)?
    pub fn has_wildcard(&self) -> bool {
        self.names.iter().any(|n| n == "*")
    }

    /// Key for [`crate::quorum::mark::observe_mark`].
    pub fn key(&self) -> ShapeKey {
        ShapeKey {
            quorum: self.keyword == SyncKeyword::Any,
            n: self.n,
            names: self.names_folded(),
        }
    }

    /// The shape as a quorum target (names folded, `n` as written).
    pub fn to_target(&self) -> QuorumTarget {
        QuorumTarget::new(&self.names, self.n)
    }

    /// No names: asynchronous.
    pub fn is_empty(&self) -> bool {
        self.names.is_empty()
    }

    /// Parsed but no commit can be acknowledged under it (see
    /// [`SyncValueClass::Blocking`]). `false` for the empty value.
    pub fn is_blocking(&self) -> bool {
        if self.strict_hold {
            return true;
        }
        if self.names.is_empty() {
            return false;
        }
        if self.n == 0 {
            return true;
        }
        !self.has_wildcard() && self.n > self.names_folded().len()
    }
}

/// Parse a value as `SHOW synchronous_standby_names` returns it.
pub fn parse_sync_value(raw: &str) -> Result<SyncValueShape, ParseError> {
    let toks = tokenize(raw)?;
    if toks.is_empty() {
        return Ok(SyncValueShape {
            keyword: SyncKeyword::Bare,
            n: 0,
            names: Vec::new(),
            strict_hold: false,
        });
    }

    let (keyword, n, parenthesised, mut i) = match &toks[0] {
        Tok::Word(w) if w.eq_ignore_ascii_case("any") || w.eq_ignore_ascii_case("first") => {
            let keyword = if w.eq_ignore_ascii_case("any") {
                SyncKeyword::Any
            } else {
                SyncKeyword::First
            };
            let Some(Tok::Num(digits)) = toks.get(1) else {
                return Err(ParseError::Syntax("expected a number after ANY/FIRST"));
            };
            (keyword, parse_number(digits)?, true, 2)
        }
        Tok::Num(digits) if toks.get(1) == Some(&Tok::LParen) => {
            (SyncKeyword::Bare, parse_number(digits)?, true, 1)
        }
        _ => (SyncKeyword::Bare, 1, false, 0),
    };

    if parenthesised {
        if toks.get(i) != Some(&Tok::LParen) {
            return Err(ParseError::Syntax("expected ("));
        }
        i += 1;
    }
    let mut names = Vec::new();
    loop {
        let Some(tok) = toks.get(i) else {
            return Err(ParseError::Syntax("expected a name"));
        };
        names.push(match tok {
            Tok::Word(w) if is_keyword(w) => {
                return Err(ParseError::Syntax("keyword used as a name"));
            }
            Tok::Word(w) => w.clone(),
            Tok::Num(d) => d.clone(),
            Tok::Quoted(q) => q.clone(),
            Tok::Star => "*".to_string(),
            _ => return Err(ParseError::Syntax("expected a name")),
        });
        i += 1;
        if toks.get(i) == Some(&Tok::Comma) {
            i += 1;
        } else {
            break;
        }
    }
    if parenthesised {
        if toks.get(i) != Some(&Tok::RParen) {
            return Err(ParseError::Syntax("expected )"));
        }
        i += 1;
    }
    if i != toks.len() {
        return Err(ParseError::Syntax("unexpected trailing input"));
    }

    let strict_hold = keyword != SyncKeyword::Any && n == 1 && names.len() == 1 && {
        let folded = names[0].to_ascii_lowercase();
        format!("FIRST 1 ({})", quote_ident(&folded)) == STRICT_NO_ELIGIBLE_PLACEHOLDER
    };
    Ok(SyncValueShape {
        keyword,
        n,
        names,
        strict_hold,
    })
}

/// Classify a raw observed value. See [`SyncValueClass`].
pub fn classify_sync_value(raw: &str) -> SyncValueClass {
    let Ok(shape) = parse_sync_value(raw) else {
        return SyncValueClass::Unparseable;
    };
    if shape.is_empty() {
        return SyncValueClass::Empty;
    }
    if shape.is_blocking() {
        return SyncValueClass::Blocking;
    }
    if is_ours(raw, &shape.to_target()) {
        return SyncValueClass::Ours;
    }
    SyncValueClass::ForeignValid
}

/// Is `raw`, after trimming, exactly what [`render_quorum_value`] emits for
/// `target` (non-strict)? This is the only definition of "ours".
pub fn is_ours(raw: &str, target: &QuorumTarget) -> bool {
    match render_quorum_value(target, false) {
        Ok(rendered) => !rendered.is_empty() && trim_pg(raw) == rendered,
        Err(_) => false,
    }
}

/// Trim PostgreSQL whitespace (not Unicode whitespace) from both ends.
pub fn trim_pg(s: &str) -> &str {
    s.trim_matches(is_pg_space)
}

/// The canonical text pg-ha writes for a quorum target.
///
/// * voters non-empty: `ANY n ("a","b")`: names lowercased, distinct, sorted
///   by name (the order `SyncManager::select_sync_standbys` uses in Quorum
///   mode), each double-quoted with embedded double quotes doubled, comma
///   separated without spaces. `n` must satisfy `1 <= n <= |names|`, else
///   `Err` (PostgreSQL would accept `n > |names|` and block every commit).
/// * no voters, `strict`: [`STRICT_NO_ELIGIBLE_PLACEHOLDER`] (writes block).
/// * no voters, not `strict`: the empty string (asynchronous).
///
/// A target with no voters and `n != 0` is inconsistent and refused, as are
/// an empty name and the name `*` (a wildcard to PostgreSQL).
pub fn render_quorum_value(target: &QuorumTarget, strict: bool) -> Result<String, RenderError> {
    // `QuorumTarget` fields are public: fold again so the text is canonical
    // whatever the caller put there.
    let names: Names = target
        .voters
        .iter()
        .map(|n| n.to_ascii_lowercase())
        .collect();
    if names.is_empty() {
        if target.n != 0 {
            return Err(RenderError::NWithoutVoters { n: target.n });
        }
        return Ok(if strict {
            STRICT_NO_ELIGIBLE_PLACEHOLDER.to_string()
        } else {
            String::new()
        });
    }
    if names.iter().any(|n| n.is_empty()) {
        return Err(RenderError::EmptyName);
    }
    if names.contains("*") {
        return Err(RenderError::WildcardName);
    }
    if target.n < 1 {
        return Err(RenderError::NTooSmall { n: target.n });
    }
    if target.n > names.len() {
        return Err(RenderError::NTooLarge {
            n: target.n,
            names: names.len(),
        });
    }
    let list = names
        .iter()
        .map(|n| quote_ident(n))
        .collect::<Vec<_>>()
        .join(",");
    Ok(format!("ANY {} ({list})", target.n))
}

// ───────────────────────────── tokenizer ─────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq)]
enum Tok {
    Word(String),
    Num(String),
    Quoted(String),
    Star,
    LParen,
    RParen,
    Comma,
}

fn is_pg_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r' | '\x0c')
}

fn is_ident_start(c: char) -> bool {
    c.is_ascii_alphabetic() || c == '_' || !c.is_ascii()
}

fn is_ident_cont(c: char) -> bool {
    is_ident_start(c) || c.is_ascii_digit() || c == '$'
}

fn is_keyword(w: &str) -> bool {
    w.eq_ignore_ascii_case("any") || w.eq_ignore_ascii_case("first")
}

fn parse_number(digits: &str) -> Result<usize, ParseError> {
    digits.parse().map_err(|_| ParseError::NumberTooLarge)
}

fn tokenize(s: &str) -> Result<Vec<Tok>, ParseError> {
    let mut out = Vec::new();
    let mut it = s.chars().peekable();
    while let Some(&c) = it.peek() {
        if is_pg_space(c) {
            it.next();
        } else if c == '(' {
            it.next();
            out.push(Tok::LParen);
        } else if c == ')' {
            it.next();
            out.push(Tok::RParen);
        } else if c == ',' {
            it.next();
            out.push(Tok::Comma);
        } else if c == '*' {
            it.next();
            out.push(Tok::Star);
        } else if c == '"' {
            it.next();
            let mut name = String::new();
            loop {
                match it.next() {
                    None => return Err(ParseError::UnterminatedQuote),
                    Some('"') => {
                        if it.peek() == Some(&'"') {
                            it.next();
                            name.push('"');
                        } else {
                            break;
                        }
                    }
                    Some(ch) => name.push(ch),
                }
            }
            if name.is_empty() {
                return Err(ParseError::EmptyName);
            }
            out.push(Tok::Quoted(name));
        } else if c.is_ascii_digit() {
            let mut d = String::new();
            while let Some(&ch) = it.peek() {
                if ch.is_ascii_digit() {
                    d.push(ch);
                    it.next();
                } else {
                    break;
                }
            }
            out.push(Tok::Num(d));
        } else if is_ident_start(c) {
            let mut w = String::new();
            while let Some(&ch) = it.peek() {
                if is_ident_cont(ch) {
                    w.push(ch);
                    it.next();
                } else {
                    break;
                }
            }
            out.push(Tok::Word(w));
        } else {
            return Err(ParseError::UnexpectedChar(c));
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests;
