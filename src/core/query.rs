//! Single-pin batch query session engine over DOD RCU columns and NEON predicates.

use alloc::string::String;
use alloc::vec::Vec;
use no_std_tool::simd::CmpOp;
use no_std_tool::{QsbrGuard, QsbrParticipant};

use crate::core::column::{
    AggregateOp, AggregateOutput, ColumnData, TableEngine, TableSnapshot,
};

/// Declarative query node evaluated under a single [`QuerySession`] QSBR pin.
#[derive(Clone, Debug)]
pub enum QueryNode<'a> {
    Get {
        entity_id: usize,
        attr: &'a str,
    },
    Link {
        from_entity_id: usize,
        link_attr: &'a str,
        target_attr: &'a str,
    },
    Range {
        entity_id: usize,
        attr: &'a str,
        len: usize,
    },
    Scan {
        attr: &'a str,
    },
    FilterGt {
        attr: &'a str,
        threshold: u32,
    },
    FilterCmp {
        attr: &'a str,
        op: CmpOp,
        threshold: u32,
    },
    CountGt {
        attr: &'a str,
        threshold: u32,
    },
    CountCmp {
        attr: &'a str,
        op: CmpOp,
        threshold: u32,
    },
    SumGt {
        attr: &'a str,
        threshold: u32,
    },
    SumCmp {
        attr: &'a str,
        op: CmpOp,
        threshold: u32,
    },
    Aggregate {
        attr: &'a str,
        op: AggregateOp,
    },
}

/// Zero-unsafe result emitted for each [`QueryNode`].
#[derive(Clone, Debug, PartialEq)]
pub enum QueryResult<'a> {
    Int(u32),
    Str(&'a str),
    Blob(&'a [u8]),
    OwnedStr(String),
    OwnedBlob(Vec<u8>),
    IntList(&'a [u32]),
    StrList(Vec<&'a str>),
    BlobList(Vec<&'a [u8]>),
    IntSum(u64),
    IntAvg(f64),
    IntMin(u32),
    IntMax(u32),
    Count(usize),
    None,
}

impl<'a> QueryResult<'a> {
    pub fn as_int(&self) -> Option<u32> {
        match self {
            Self::Int(v) => Some(*v),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s),
            Self::OwnedStr(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn as_blob(&self) -> Option<&[u8]> {
        match self {
            Self::Blob(b) => Some(b),
            Self::OwnedBlob(b) => Some(b.as_slice()),
            _ => None,
        }
    }

    pub fn as_int_slice(&self) -> Option<&[u32]> {
        match self {
            Self::IntList(s) => Some(s),
            _ => None,
        }
    }
}

enum CachedCol<'a> {
    Int(&'a ColumnData<u32>),
    Str(&'a ColumnData<String>),
    Blob(&'a ColumnData<Vec<u8>>),
}

#[inline(always)]
fn attr_matches(cached: &str, attr: &str) -> bool {
    (cached.len() == attr.len() && core::ptr::eq(cached.as_ptr(), attr.as_ptr()))
        || cached == attr
}

#[inline]
fn resolve_col<'g, const MAX_THREADS: usize>(
    snap: &'g TableSnapshot<MAX_THREADS>,
    guard: &'g QsbrGuard<'_, MAX_THREADS>,
    attr: &str,
) -> Option<CachedCol<'g>> {
    if let Some(arr) = snap.int_cols.get(attr) {
        return Some(CachedCol::Int(arr.load(guard)));
    }
    if let Some(arr) = snap.str_cols.get(attr) {
        return Some(CachedCol::Str(arr.load(guard)));
    }
    if let Some(arr) = snap.blob_cols.get(attr) {
        return Some(CachedCol::Blob(arr.load(guard)));
    }
    None
}

#[inline]
fn resolve_int_col<'g, const MAX_THREADS: usize>(
    snap: &'g TableSnapshot<MAX_THREADS>,
    guard: &'g QsbrGuard<'_, MAX_THREADS>,
    attr: &str,
    cached_attr: &mut &'g str,
    cached_col: &mut Option<CachedCol<'g>>,
) -> Option<&'g ColumnData<u32>> {
    if let Some(CachedCol::Int(col)) = *cached_col
        && attr_matches(cached_attr, attr)
    {
        return Some(col);
    }
    let arr = snap.int_cols.get(attr)?;
    let col = arr.load(guard);
    *cached_attr = snap
        .int_cols
        .get_key_value(attr)
        .map_or("", |(k, _)| k.as_str());
    *cached_col = Some(CachedCol::Int(col));
    Some(col)
}

/// Wait-free query session pinning the calling thread once across all nodes in a batch.
pub struct QuerySession<'p, 't, const MAX_THREADS: usize> {
    guard: QsbrGuard<'p, MAX_THREADS>,
    table: &'t TableEngine<MAX_THREADS>,
    scratch_u32: Vec<u32>,
}

impl<'p, 't, const MAX_THREADS: usize> QuerySession<'p, 't, MAX_THREADS> {
    #[inline]
    pub fn new(
        participant: &'p mut QsbrParticipant<'t, MAX_THREADS>,
        table: &'t TableEngine<MAX_THREADS>,
    ) -> Self {
        Self {
            guard: participant.pin(),
            table,
            scratch_u32: Vec::new(),
        }
    }

    #[inline]
    pub(crate) fn execute_batch_with_scratch(
        guard: &QsbrGuard<'_, MAX_THREADS>,
        table: &TableEngine<MAX_THREADS>,
        scratch_u32: &mut Vec<u32>,
        nodes: &[QueryNode<'_>],
        mut cb: impl FnMut(QueryResult<'_>),
    ) {
        let snap = table.load_snapshot(guard);
        let mut cached_attr: &str = "";
        let mut cached_col: Option<CachedCol<'_>> = None;

        for node in nodes {
            match node {
                QueryNode::Get { entity_id, attr } => {
                    let Some(&row) = snap.entity_to_row.get(entity_id) else {
                        cb(QueryResult::None);
                        continue;
                    };
                    let col_opt = if cached_col.is_some() && attr_matches(cached_attr, attr) {
                        cached_col.as_ref()
                    } else {
                        cached_col = resolve_col(snap, guard, attr);
                        cached_attr = if cached_col.is_some() {
                            snap.int_cols
                                .get_key_value(*attr)
                                .map(|(k, _)| k.as_str())
                                .or_else(|| {
                                    snap.str_cols
                                        .get_key_value(*attr)
                                        .map(|(k, _)| k.as_str())
                                })
                                .or_else(|| {
                                    snap.blob_cols
                                        .get_key_value(*attr)
                                        .map(|(k, _)| k.as_str())
                                })
                                .unwrap_or("")
                        } else {
                            ""
                        };
                        cached_col.as_ref()
                    };
                    match col_opt {
                        Some(CachedCol::Int(c)) => {
                            if let Some(&v) = c.get(row) {
                                cb(QueryResult::Int(v));
                            } else {
                                cb(QueryResult::None);
                            }
                        }
                        Some(CachedCol::Str(c)) => {
                            if let Some(s) = c.get(row) {
                                cb(QueryResult::Str(s.as_str()));
                            } else {
                                cb(QueryResult::None);
                            }
                        }
                        Some(CachedCol::Blob(c)) => {
                            if let Some(b) = c.get(row) {
                                cb(QueryResult::Blob(b.as_slice()));
                            } else {
                                cb(QueryResult::None);
                            }
                        }
                        None => cb(QueryResult::None),
                    }
                }
                QueryNode::Link {
                    from_entity_id,
                    link_attr,
                    target_attr,
                } => {
                    let target_id = snap
                        .entity_to_row
                        .get(from_entity_id)
                        .and_then(|&row| snap.int_cols.get(*link_attr)?.load(guard).get(row))
                        .map(|&id| id as usize);
                    if let Some(tid) = target_id
                        && let Some(&trow) = snap.entity_to_row.get(&tid)
                    {
                        match resolve_col(snap, guard, target_attr) {
                            Some(CachedCol::Int(c)) => {
                                cb(c.get(trow).map_or(QueryResult::None, |&v| QueryResult::Int(v)));
                            }
                            Some(CachedCol::Str(c)) => {
                                cb(c.get(trow)
                                    .map_or(QueryResult::None, |s| QueryResult::Str(s.as_str())));
                            }
                            Some(CachedCol::Blob(c)) => {
                                cb(c.get(trow)
                                    .map_or(QueryResult::None, |b| QueryResult::Blob(b.as_slice())));
                            }
                            None => cb(QueryResult::None),
                        }
                    } else {
                        cb(QueryResult::None);
                    }
                }
                QueryNode::Range {
                    entity_id,
                    attr,
                    len,
                } => {
                    scratch_u32.clear();
                    if let Some(col) =
                        resolve_int_col(snap, guard, attr, &mut cached_attr, &mut cached_col)
                    {
                        for offset in 0..*len {
                            let eid = entity_id.saturating_add(offset);
                            if let Some(&row) = snap.entity_to_row.get(&eid)
                                && let Some(&v) = col.get(row)
                            {
                                scratch_u32.push(v);
                            }
                        }
                        if scratch_u32.is_empty() {
                            cb(QueryResult::None);
                        } else {
                            cb(QueryResult::IntList(scratch_u32));
                        }
                    } else {
                        cb(QueryResult::None);
                    }
                }
                QueryNode::Scan { attr } => {
                    if let Some(col) =
                        resolve_int_col(snap, guard, attr, &mut cached_attr, &mut cached_col)
                    {
                        scratch_u32.clear();
                        for page in col.pages() {
                            for (idx, val) in page.data.iter().enumerate() {
                                if page.is_valid(idx) {
                                    scratch_u32.push(*val);
                                }
                            }
                        }
                        cb(QueryResult::IntList(scratch_u32));
                    } else if let Some(arr) = snap.str_cols.get(*attr) {
                        let col = arr.load(guard);
                        let mut out = Vec::new();
                        for page in col.pages() {
                            for (idx, val) in page.data.iter().enumerate() {
                                if page.is_valid(idx) {
                                    out.push(val.as_str());
                                }
                            }
                        }
                        cb(QueryResult::StrList(out));
                    } else if let Some(arr) = snap.blob_cols.get(*attr) {
                        let col = arr.load(guard);
                        let mut out = Vec::new();
                        for page in col.pages() {
                            for (idx, val) in page.data.iter().enumerate() {
                                if page.is_valid(idx) {
                                    out.push(val.as_slice());
                                }
                            }
                        }
                        cb(QueryResult::BlobList(out));
                    } else {
                        cb(QueryResult::None);
                    }
                }
                QueryNode::FilterGt { attr, threshold } => {
                    if let Some(col) =
                        resolve_int_col(snap, guard, attr, &mut cached_attr, &mut cached_col)
                    {
                        let _ = col.filter_gt_into(*threshold, scratch_u32);
                        cb(QueryResult::IntList(scratch_u32));
                    } else {
                        cb(QueryResult::None);
                    }
                }
                QueryNode::FilterCmp {
                    attr,
                    op,
                    threshold,
                } => {
                    if let Some(col) =
                        resolve_int_col(snap, guard, attr, &mut cached_attr, &mut cached_col)
                    {
                        let _ = col.filter_cmp_into(*op, *threshold, scratch_u32);
                        cb(QueryResult::IntList(scratch_u32));
                    } else {
                        cb(QueryResult::None);
                    }
                }
                QueryNode::CountGt { attr, threshold } => {
                    if let Some(col) =
                        resolve_int_col(snap, guard, attr, &mut cached_attr, &mut cached_col)
                    {
                        cb(QueryResult::Count(col.count_gt(*threshold)));
                    } else {
                        cb(QueryResult::None);
                    }
                }
                QueryNode::CountCmp {
                    attr,
                    op,
                    threshold,
                } => {
                    if let Some(col) =
                        resolve_int_col(snap, guard, attr, &mut cached_attr, &mut cached_col)
                    {
                        cb(QueryResult::Count(col.count_cmp(*op, *threshold)));
                    } else {
                        cb(QueryResult::None);
                    }
                }
                QueryNode::SumGt { attr, threshold } => {
                    if let Some(col) =
                        resolve_int_col(snap, guard, attr, &mut cached_attr, &mut cached_col)
                    {
                        cb(QueryResult::IntSum(col.sum_gt(*threshold)));
                    } else {
                        cb(QueryResult::None);
                    }
                }
                QueryNode::SumCmp {
                    attr,
                    op,
                    threshold,
                } => {
                    if let Some(col) =
                        resolve_int_col(snap, guard, attr, &mut cached_attr, &mut cached_col)
                    {
                        cb(QueryResult::IntSum(col.sum_cmp(*op, *threshold)));
                    } else {
                        cb(QueryResult::None);
                    }
                }
                QueryNode::Aggregate { attr, op } => {
                    if let Some(col) =
                        resolve_int_col(snap, guard, attr, &mut cached_attr, &mut cached_col)
                    {
                        match col.aggregate(*op) {
                            Some(AggregateOutput::Sum(v)) => cb(QueryResult::IntSum(v)),
                            Some(AggregateOutput::Avg(v)) => cb(QueryResult::IntAvg(v)),
                            Some(AggregateOutput::Min(v)) => cb(QueryResult::IntMin(v)),
                            Some(AggregateOutput::Max(v)) => cb(QueryResult::IntMax(v)),
                            Some(AggregateOutput::Count(v)) => cb(QueryResult::Count(v)),
                            None => cb(QueryResult::None),
                        }
                    } else {
                        cb(QueryResult::None);
                    }
                }
            }
        }
    }

    /// Executes a batch of [`QueryNode`]s under the active QSBR pin, streaming results to `cb`.
    pub fn execute_batch(&mut self, nodes: &[QueryNode<'_>], cb: impl FnMut(QueryResult<'_>)) {
        Self::execute_batch_with_scratch(
            &self.guard,
            self.table,
            &mut self.scratch_u32,
            nodes,
            cb,
        );
    }
}
