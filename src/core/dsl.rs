//! Minimalist hardware-affinity schema & query syntax primitives:
//!
//! 1. [`cddb_table!`]: Declarative Rust schema macro generating `to_entity_data`,
//!    `from_entity_data`, `to_write_command`, and `COLUMNS` with zero runtime overhead.
//! 2. [`cddb_query!`]: Zero-allocation compile-time batch query macro expanding straight
//!    into a stack `[QueryNode<'_>; N]` slice for single-pin `execute_batch`.
//! 3. [`parse_query`]: Zero-copy hand-written `#![no_std]` text query parser for CLI / dynamic callers.

use alloc::string::String;
use alloc::vec::Vec;
use core::fmt;
use no_std_tool::simd::CmpOp;

use crate::core::column::AggregateOp;
use crate::core::commands::EntityData;
use crate::core::query::QueryNode;

/// Trait bridging typed struct fields (`u32`, `String`, `Vec<u8>`) to [`EntityData`] in [`cddb_table!`].
pub trait CddbFieldCodec: Sized {
    fn put_into(self, key: &str, out: &mut EntityData);
    fn get_from(key: &str, src: &EntityData) -> Option<Self>;
}

impl CddbFieldCodec for u32 {
    #[inline]
    fn put_into(self, key: &str, out: &mut EntityData) {
        out.insert_int(key, self);
    }

    #[inline]
    fn get_from(key: &str, src: &EntityData) -> Option<Self> {
        src.attributes_int.get(key).copied()
    }
}

impl CddbFieldCodec for String {
    #[inline]
    fn put_into(self, key: &str, out: &mut EntityData) {
        out.insert_str(key, self);
    }

    #[inline]
    fn get_from(key: &str, src: &EntityData) -> Option<Self> {
        src.attributes.get(key).cloned()
    }
}

impl CddbFieldCodec for Vec<u8> {
    #[inline]
    fn put_into(self, key: &str, out: &mut EntityData) {
        out.insert_blob(key, self);
    }

    #[inline]
    fn get_from(key: &str, src: &EntityData) -> Option<Self> {
        src.attributes_blob.get(key).cloned()
    }
}

/// Declares a typed `cdDB` entity schema (`u32`, `String`, `Vec<u8>`) with zero proc-macro bloat.
///
/// Generates `COLUMNS`, `to_entity_data`, `from_entity_data`, and `to_write_command`.
#[macro_export]
macro_rules! cddb_table {
    (
        $(#[$meta:meta])*
        $vis:vis struct $name:ident {
            $( $fvis:vis $field:ident : $ty:ty ),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Clone, Debug, PartialEq, Eq)]
        $vis struct $name {
            $( $fvis $field : $ty, )+
        }

        impl $name {
            /// Declared schema column names in field order.
            pub const COLUMNS: &'static [&'static str] = &[ $( stringify!($field) ),+ ];

            /// Encodes this typed record into an [`EntityData`] row keyed by `entity_id`.
            pub fn to_entity_data(&self, entity_id: usize) -> $crate::EntityData {
                let mut out = $crate::EntityData::new_empty(entity_id);
                $(
                    $crate::CddbFieldCodec::put_into(
                        ::core::clone::Clone::clone(&self.$field),
                        stringify!($field),
                        &mut out,
                    );
                )+
                out
            }

            /// Wraps [`Self::to_entity_data`] as a [`WriteCommand::Insert`].
            pub fn to_write_command(&self, entity_id: usize) -> $crate::WriteCommand {
                $crate::WriteCommand::Insert(self.to_entity_data(entity_id))
            }

            /// Reconstructs a typed record from [`EntityData`], returning `None` if any field is missing.
            pub fn from_entity_data(src: &$crate::EntityData) -> ::core::option::Option<Self> {
                ::core::option::Option::Some(Self {
                    $(
                        $field: <$ty as $crate::CddbFieldCodec>::get_from(stringify!($field), src)?,
                    )+
                })
            }
        }
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __cddb_agg_op {
    (sum) => { $crate::AggregateOp::Sum };
    (SUM) => { $crate::AggregateOp::Sum };
    (avg) => { $crate::AggregateOp::Avg };
    (AVG) => { $crate::AggregateOp::Avg };
    (min) => { $crate::AggregateOp::Min };
    (MIN) => { $crate::AggregateOp::Min };
    (max) => { $crate::AggregateOp::Max };
    (MAX) => { $crate::AggregateOp::Max };
    (count) => { $crate::AggregateOp::Count };
    (COUNT) => { $crate::AggregateOp::Count };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __cddb_cmp_op {
    (>) => { $crate::CmpOp::Gt };
    (>=) => { $crate::CmpOp::Ge };
    (<) => { $crate::CmpOp::Lt };
    (<=) => { $crate::CmpOp::Le };
    (==) => { $crate::CmpOp::Eq };
}

#[doc(hidden)]
#[macro_export]
macro_rules! __cddb_query_acc {
    (@acc [$($out:expr),*]) => {
        [$($out),*]
    };
    (@acc [$($out:expr),*] get $id:expr => $attr:expr $(, $($rest:tt)*)?) => {
        $crate::__cddb_query_acc!(
            @acc [$($out,)* $crate::QueryNode::Get { entity_id: $id, attr: $attr }]
            $($($rest)*)?
        )
    };
    (@acc [$($out:expr),*] link $from:tt -> $link:tt => $target:expr $(, $($rest:tt)*)?) => {
        $crate::__cddb_query_acc!(
            @acc [$($out,)* $crate::QueryNode::Link { from_entity_id: $from, link_attr: $link, target_attr: $target }]
            $($($rest)*)?
        )
    };
    (@acc [$($out:expr),*] range $start:expr, $len:expr => $attr:expr $(, $($rest:tt)*)?) => {
        $crate::__cddb_query_acc!(
            @acc [$($out,)* $crate::QueryNode::Range { entity_id: $start, attr: $attr, len: $len }]
            $($($rest)*)?
        )
    };
    (@acc [$($out:expr),*] scan $attr:expr $(, $($rest:tt)*)?) => {
        $crate::__cddb_query_acc!(
            @acc [$($out,)* $crate::QueryNode::Scan { attr: $attr }]
            $($($rest)*)?
        )
    };
    (@acc [$($out:expr),*] count $attr:tt $op:tt $val:expr $(, $($rest:tt)*)?) => {
        $crate::__cddb_query_acc!(
            @acc [$($out,)* $crate::QueryNode::CountCmp { attr: $attr, op: $crate::__cddb_cmp_op!($op), threshold: $val }]
            $($($rest)*)?
        )
    };
    (@acc [$($out:expr),*] sum $attr:tt $op:tt $val:expr $(, $($rest:tt)*)?) => {
        $crate::__cddb_query_acc!(
            @acc [$($out,)* $crate::QueryNode::SumCmp { attr: $attr, op: $crate::__cddb_cmp_op!($op), threshold: $val }]
            $($($rest)*)?
        )
    };
    (@acc [$($out:expr),*] filter $attr:tt $op:tt $val:expr $(, $($rest:tt)*)?) => {
        $crate::__cddb_query_acc!(
            @acc [$($out,)* $crate::QueryNode::FilterCmp { attr: $attr, op: $crate::__cddb_cmp_op!($op), threshold: $val }]
            $($($rest)*)?
        )
    };
    (@acc [$($out:expr),*] agg $attr:expr => $op:ident $(, $($rest:tt)*)?) => {
        $crate::__cddb_query_acc!(
            @acc [$($out,)* $crate::QueryNode::Aggregate { attr: $attr, op: $crate::__cddb_agg_op!($op) }]
            $($($rest)*)?
        )
    };
}

/// Compiles declarative batch queries into a zero-allocation `[QueryNode<'_>; N]` stack array.
///
/// Supported forms:
/// - `get id => "attr"`
/// - `link id -> "link_attr" => "target_attr"`
/// - `range start, len => "attr"`
/// - `scan "attr"`
/// - `count "attr" (>|>=|<|<=|==) threshold`
/// - `sum "attr" (>|>=|<|<=|==) threshold`
/// - `filter "attr" (>|>=|<|<=|==) threshold`
/// - `agg "attr" => (sum|avg|min|max|count)`
#[macro_export]
macro_rules! cddb_query {
    () => {
        [] as [$crate::QueryNode<'_>; 0]
    };
    ($($body:tt)*) => {
        $crate::__cddb_query_acc!(@acc [] $($body)*)
    };
}

/// Zero-allocation syntax error emitted by [`parse_query`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryParseError {
    pub line: usize,
    pub message: &'static str,
}

impl fmt::Display for QueryParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "line {}: {}", self.line, self.message)
    }
}

fn unquote(tok: &str) -> &str {
    let bytes = tok.as_bytes();
    if bytes.len() >= 2
        && ((bytes[0] == b'"' && bytes[bytes.len() - 1] == b'"')
            || (bytes[0] == b'\'' && bytes[bytes.len() - 1] == b'\''))
    {
        &tok[1..tok.len() - 1]
    } else {
        tok
    }
}

fn parse_cmp_op(tok: &str) -> Option<CmpOp> {
    match tok {
        ">" => Some(CmpOp::Gt),
        ">=" => Some(CmpOp::Ge),
        "<" => Some(CmpOp::Lt),
        "<=" => Some(CmpOp::Le),
        "==" | "=" => Some(CmpOp::Eq),
        _ => None,
    }
}

fn parse_agg_op(tok: &str) -> Option<AggregateOp> {
    if tok.eq_ignore_ascii_case("SUM") {
        Some(AggregateOp::Sum)
    } else if tok.eq_ignore_ascii_case("AVG") {
        Some(AggregateOp::Avg)
    } else if tok.eq_ignore_ascii_case("MIN") {
        Some(AggregateOp::Min)
    } else if tok.eq_ignore_ascii_case("MAX") {
        Some(AggregateOp::Max)
    } else if tok.eq_ignore_ascii_case("COUNT") {
        Some(AggregateOp::Count)
    } else {
        None
    }
}

fn split_predicate(rest: &str) -> Option<(&str, CmpOp, u32)> {
    // Support both whitespace-separated (`event_ts <= 100`) and compact (`event_ts<=100`).
    for (sym, op) in [
        (">=", CmpOp::Ge),
        ("<=", CmpOp::Le),
        ("==", CmpOp::Eq),
        (">", CmpOp::Gt),
        ("<", CmpOp::Lt),
        ("=", CmpOp::Eq),
    ] {
        if let Some((lhs, rhs)) = rest.split_once(sym) {
            let attr = unquote(lhs.trim());
            let rhs_clean = rhs.trim().trim_end_matches(';');
            let val = rhs_clean.parse::<u32>().ok()?;
            if !attr.is_empty() {
                return Some((attr, op, val));
            }
        }
    }
    None
}

fn strip_comment(line: &str) -> &str {
    let mut s = line;
    if let Some((head, _)) = s.split_once('#') {
        s = head;
    }
    if let Some((head, _)) = s.split_once("--") {
        s = head;
    }
    s
}

/// Zero-copy parser turning lightweight `cdDB` text statements into [`QueryNode<'a>`]s.
///
/// Supported statements (newline or `;` separated, `#`/`--` comments allowed):
/// - `GET <id>.<attr>` or `GET <id> <attr>`
/// - `LINK <id>.<link_attr> -> <target_attr>`
/// - `RANGE <start>..<len> <attr>` or `RANGE <start> <len> <attr>`
/// - `SCAN <attr>`
/// - `COUNT <attr> <op> <u32>` (`>`, `>=`, `<`, `<=`, `==`, `=`)
/// - `SUM <attr> <op> <u32>`
/// - `FILTER <attr> <op> <u32>`
/// - `AGG <attr> <SUM|AVG|MIN|MAX|COUNT>`
pub fn parse_query<'a>(input: &'a str) -> Result<Vec<QueryNode<'a>>, QueryParseError> {
    let mut nodes = Vec::new();
    for (line_idx, raw_line) in input.lines().enumerate() {
        let line_no = line_idx + 1;
        let clean_line = strip_comment(raw_line);
        for raw_stmt in clean_line.split(';') {
            let stmt = raw_stmt.trim();
            if stmt.is_empty() {
                continue;
            }
            let err = |message: &'static str| QueryParseError {
                line: line_no,
                message,
            };
            let mut parts = stmt.splitn(2, char::is_whitespace);
            let kw = parts.next().unwrap_or("");
            let rest = parts.next().unwrap_or("").trim();

            if kw.eq_ignore_ascii_case("GET") {
                let mut toks = rest.split_whitespace();
                let first = toks.next().ok_or_else(|| err("expected GET target"))?;
                let (id_str, attr_str) = if let Some((id_s, a_s)) = first.split_once('.') {
                    if toks.next().is_some() {
                        return Err(err("unexpected trailing token in GET"));
                    }
                    (id_s, unquote(a_s))
                } else {
                    let a_s = toks.next().ok_or_else(|| err("expected attribute name in GET"))?;
                    if toks.next().is_some() {
                        return Err(err("unexpected trailing token in GET"));
                    }
                    (first, unquote(a_s))
                };
                let entity_id = id_str
                    .parse::<usize>()
                    .map_err(|_| err("invalid entity_id in GET"))?;
                if attr_str.is_empty() {
                    return Err(err("empty attribute name in GET"));
                }
                nodes.push(QueryNode::Get {
                    entity_id,
                    attr: attr_str,
                });
            } else if kw.eq_ignore_ascii_case("LINK") {
                let (lhs, rhs) = rest
                    .split_once("->")
                    .ok_or_else(|| err("expected '->' in LINK"))?;
                let mut ltoks = lhs.split_whitespace();
                let first = ltoks.next().ok_or_else(|| err("expected source in LINK"))?;
                let (id_str, link_attr) = if let Some((id_s, l_s)) = first.split_once('.') {
                    if ltoks.next().is_some() {
                        return Err(err("unexpected token before '->' in LINK"));
                    }
                    (id_s, unquote(l_s))
                } else {
                    let l_s = ltoks.next().ok_or_else(|| err("expected link_attr in LINK"))?;
                    if ltoks.next().is_some() {
                        return Err(err("unexpected token before '->' in LINK"));
                    }
                    (first, unquote(l_s))
                };
                let from_entity_id = id_str
                    .parse::<usize>()
                    .map_err(|_| err("invalid entity_id in LINK"))?;
                let mut rtoks = rhs.split_whitespace();
                let target_attr = rtoks
                    .next()
                    .map(unquote)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| err("expected target_attr after '->' in LINK"))?;
                if rtoks.next().is_some() {
                    return Err(err("unexpected trailing token in LINK"));
                }
                nodes.push(QueryNode::Link {
                    from_entity_id,
                    link_attr,
                    target_attr,
                });
            } else if kw.eq_ignore_ascii_case("RANGE") {
                let mut toks = rest.split_whitespace();
                let first = toks.next().ok_or_else(|| err("expected start in RANGE"))?;
                let (start_s, len_s, attr_s) = if let Some((s, l)) = first.split_once("..") {
                    let a = toks.next().ok_or_else(|| err("expected attr in RANGE"))?;
                    (s, l, a)
                } else {
                    let l = toks.next().ok_or_else(|| err("expected len in RANGE"))?;
                    let a = toks.next().ok_or_else(|| err("expected attr in RANGE"))?;
                    (first, l, a)
                };
                if toks.next().is_some() {
                    return Err(err("unexpected trailing token in RANGE"));
                }
                let entity_id = start_s
                    .parse::<usize>()
                    .map_err(|_| err("invalid start id in RANGE"))?;
                let len = len_s.parse::<usize>().map_err(|_| err("invalid len in RANGE"))?;
                let attr = unquote(attr_s);
                if attr.is_empty() {
                    return Err(err("empty attribute name in RANGE"));
                }
                nodes.push(QueryNode::Range {
                    entity_id,
                    attr,
                    len,
                });
            } else if kw.eq_ignore_ascii_case("SCAN") {
                let mut toks = rest.split_whitespace();
                let attr = toks
                    .next()
                    .map(unquote)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| err("expected attribute in SCAN"))?;
                if toks.next().is_some() {
                    return Err(err("unexpected trailing token in SCAN"));
                }
                nodes.push(QueryNode::Scan { attr });
            } else if kw.eq_ignore_ascii_case("COUNT") {
                let (attr, op, threshold) =
                    split_predicate(rest).ok_or_else(|| err("invalid COUNT predicate"))?;
                nodes.push(QueryNode::CountCmp {
                    attr,
                    op,
                    threshold,
                });
            } else if kw.eq_ignore_ascii_case("SUM") {
                let (attr, op, threshold) =
                    split_predicate(rest).ok_or_else(|| err("invalid SUM predicate"))?;
                nodes.push(QueryNode::SumCmp {
                    attr,
                    op,
                    threshold,
                });
            } else if kw.eq_ignore_ascii_case("FILTER") {
                let (attr, op, threshold) =
                    split_predicate(rest).ok_or_else(|| err("invalid FILTER predicate"))?;
                nodes.push(QueryNode::FilterCmp {
                    attr,
                    op,
                    threshold,
                });
            } else if kw.eq_ignore_ascii_case("AGG") {
                let mut toks = rest.split_whitespace();
                let attr = toks
                    .next()
                    .map(unquote)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| err("expected attribute in AGG"))?;
                let op_tok = toks.next().ok_or_else(|| err("expected op in AGG"))?;
                if toks.next().is_some() {
                    return Err(err("unexpected trailing token in AGG"));
                }
                let op = parse_agg_op(op_tok).ok_or_else(|| err("unknown AGG operator"))?;
                nodes.push(QueryNode::Aggregate { attr, op });
            } else if parse_cmp_op(kw).is_some() {
                return Err(err("missing query verb before operator"));
            } else {
                return Err(err("unknown query command"));
            }
        }
    }
    Ok(nodes)
}
