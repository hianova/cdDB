//! Single-pin batch query session engine over DOD RCU columns and NEON predicates.

use alloc::string::String;
use alloc::vec::Vec;
use no_std_tool::simd::CmpOp;
use no_std_tool::{QsbrGuard, QsbrParticipant};

use crate::core::column::{AggregateOp, AggregateOutput, TableEngine};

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

/// Wait-free query session pinning the calling thread once across all nodes in a batch.
pub struct QuerySession<'p, 't, const BLOOM_WORDS: usize, const MAX_THREADS: usize> {
    guard: QsbrGuard<'p, MAX_THREADS>,
    table: &'t TableEngine<BLOOM_WORDS, MAX_THREADS>,
    scratch_u32: Vec<u32>,
}

impl<'p, 't, const BLOOM_WORDS: usize, const MAX_THREADS: usize>
    QuerySession<'p, 't, BLOOM_WORDS, MAX_THREADS>
{
    #[inline]
    pub fn new(
        participant: &'p mut QsbrParticipant<'t, MAX_THREADS>,
        table: &'t TableEngine<BLOOM_WORDS, MAX_THREADS>,
    ) -> Self {
        Self {
            guard: participant.pin(),
            table,
            scratch_u32: Vec::new(),
        }
    }

    #[inline]
    fn get_attr<'s>(&'s self, entity_id: usize, attr: &str) -> QueryResult<'s>
    where
        'p: 's,
    {
        if !self.table.may_contain(entity_id) {
            return QueryResult::None;
        }
        let snap = self.table.load_snapshot(&self.guard);
        let Some(&row) = snap.entity_to_row.get(&entity_id) else {
            return QueryResult::None;
        };
        if let Some(arr) = snap.int_cols.get(attr)
            && let Some(&v) = arr.load(&self.guard).get(row)
        {
            return QueryResult::Int(v);
        }
        if let Some(arr) = snap.str_cols.get(attr)
            && let Some(s) = arr.load(&self.guard).get(row)
        {
            return QueryResult::Str(s.as_str());
        }
        if let Some(arr) = snap.blob_cols.get(attr)
            && let Some(b) = arr.load(&self.guard).get(row)
        {
            return QueryResult::Blob(b.as_slice());
        }
        QueryResult::None
    }

    /// Executes a batch of [`QueryNode`]s under the active QSBR pin, streaming results to `cb`.
    pub fn execute_batch(&mut self, nodes: &[QueryNode<'_>], mut cb: impl FnMut(QueryResult<'_>)) {
        for node in nodes {
            match node {
                QueryNode::Get { entity_id, attr } => {
                    cb(self.get_attr(*entity_id, attr));
                }
                QueryNode::Link {
                    from_entity_id,
                    link_attr,
                    target_attr,
                } => {
                    let target_id = match self.get_attr(*from_entity_id, link_attr) {
                        QueryResult::Int(id) => Some(id as usize),
                        _ => None,
                    };
                    if let Some(tid) = target_id {
                        cb(self.get_attr(tid, target_attr));
                    } else {
                        cb(QueryResult::None);
                    }
                }
                QueryNode::Range {
                    entity_id,
                    attr,
                    len,
                } => {
                    self.scratch_u32.clear();
                    let snap = self.table.load_snapshot(&self.guard);
                    if let Some(arr) = snap.int_cols.get(*attr) {
                        let col = arr.load(&self.guard);
                        for offset in 0..*len {
                            let eid = entity_id.saturating_add(offset);
                            if let Some(&row) = snap.entity_to_row.get(&eid)
                                && let Some(&v) = col.get(row)
                            {
                                self.scratch_u32.push(v);
                            }
                        }
                        if self.scratch_u32.is_empty() {
                            cb(QueryResult::None);
                        } else {
                            cb(QueryResult::IntList(&self.scratch_u32));
                        }
                    } else {
                        cb(QueryResult::None);
                    }
                }
                QueryNode::Scan { attr } => {
                    let snap = self.table.load_snapshot(&self.guard);
                    if let Some(arr) = snap.int_cols.get(*attr) {
                        let col = arr.load(&self.guard);
                        self.scratch_u32.clear();
                        for page in col.pages() {
                            for (idx, val) in page.data.iter().enumerate() {
                                if page.is_valid(idx) {
                                    self.scratch_u32.push(*val);
                                }
                            }
                        }
                        cb(QueryResult::IntList(&self.scratch_u32));
                    } else if let Some(arr) = snap.str_cols.get(*attr) {
                        let col = arr.load(&self.guard);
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
                        let col = arr.load(&self.guard);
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
                    let snap = self.table.load_snapshot(&self.guard);
                    if let Some(arr) = snap.int_cols.get(*attr) {
                        let col = arr.load(&self.guard);
                        let _ = col.filter_gt_into(*threshold, &mut self.scratch_u32);
                        cb(QueryResult::IntList(&self.scratch_u32));
                    } else {
                        cb(QueryResult::None);
                    }
                }
                QueryNode::FilterCmp {
                    attr,
                    op,
                    threshold,
                } => {
                    let snap = self.table.load_snapshot(&self.guard);
                    if let Some(arr) = snap.int_cols.get(*attr) {
                        let col = arr.load(&self.guard);
                        let _ = col.filter_cmp_into(*op, *threshold, &mut self.scratch_u32);
                        cb(QueryResult::IntList(&self.scratch_u32));
                    } else {
                        cb(QueryResult::None);
                    }
                }
                QueryNode::CountGt { attr, threshold } => {
                    let snap = self.table.load_snapshot(&self.guard);
                    if let Some(arr) = snap.int_cols.get(*attr) {
                        let cnt = arr.load(&self.guard).count_gt(*threshold);
                        cb(QueryResult::Count(cnt));
                    } else {
                        cb(QueryResult::None);
                    }
                }
                QueryNode::CountCmp {
                    attr,
                    op,
                    threshold,
                } => {
                    let snap = self.table.load_snapshot(&self.guard);
                    if let Some(arr) = snap.int_cols.get(*attr) {
                        let cnt = arr.load(&self.guard).count_cmp(*op, *threshold);
                        cb(QueryResult::Count(cnt));
                    } else {
                        cb(QueryResult::None);
                    }
                }
                QueryNode::SumGt { attr, threshold } => {
                    let snap = self.table.load_snapshot(&self.guard);
                    if let Some(arr) = snap.int_cols.get(*attr) {
                        let sum = arr.load(&self.guard).sum_gt(*threshold);
                        cb(QueryResult::IntSum(sum));
                    } else {
                        cb(QueryResult::None);
                    }
                }
                QueryNode::SumCmp {
                    attr,
                    op,
                    threshold,
                } => {
                    let snap = self.table.load_snapshot(&self.guard);
                    if let Some(arr) = snap.int_cols.get(*attr) {
                        let sum = arr.load(&self.guard).sum_cmp(*op, *threshold);
                        cb(QueryResult::IntSum(sum));
                    } else {
                        cb(QueryResult::None);
                    }
                }
                QueryNode::Aggregate { attr, op } => {
                    let snap = self.table.load_snapshot(&self.guard);
                    if let Some(arr) = snap.int_cols.get(*attr) {
                        match arr.load(&self.guard).aggregate(*op) {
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
}
