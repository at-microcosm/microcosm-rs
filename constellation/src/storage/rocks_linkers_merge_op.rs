use bincode::Options as _;
use metrics::counter;
use rocksdb::MergeOperands;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use tracing::warn;

use crate::storage::rocks_store::{_bincode_opts, DidId, RKey, TargetLinkers};

/// never used to start a bincode varint (reserved, so, slight future danger,
/// but i think our bincode version is no longer developed)
const EXT_MARKER: u8 = 255; // 254 is also never used here (u128)

#[derive(Debug, thiserror::Error)]
pub enum LinkersOpError {
    #[error("bincode: {0}")]
    Bincode(#[from] bincode::Error),
    #[error("unknown extension kind: {0}")]
    UnknownKind(u8),
    #[error("missing extension `kind` byte")]
    MissingKind,
    #[error("base value has unexpected extension marker")]
    BaseValueHasTag,
    #[error("remove list out of order")]
    RemovesNotSorted,
}

impl LinkersOpError {
    fn kind_label(&self) -> &'static str {
        match self {
            Self::Bincode(_) => "bincode",
            Self::UnknownKind(_) => "unknown_kind",
            Self::MissingKind => "missing_kind",
            Self::BaseValueHasTag => "tagged_base",
            Self::RemovesNotSorted => "removes_not_sorted",
        }
    }
}

/// version the new merge-operand (/value) type
#[repr(u8)]
enum ExtKind {
    Patch = 1,
}

impl ExtKind {
    fn from_byte(b: u8) -> Option<Self> {
        match b {
            b if b == Self::Patch as u8 => Some(Self::Patch),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum MergePart {
    Base,
    Operand,
}

impl MergePart {
    fn label(&self) -> &'static str {
        match self {
            Self::Base => "base",
            Self::Operand => "operand",
        }
    }
}

/// to-merge backlinks list changes
///
/// critical: `remove` list *must* be kept in sorted order
#[derive(Debug, Default, Serialize, Deserialize, PartialEq)]
struct LinkersPatch {
    /// sorted, deduped
    remove: Vec<(DidId, RKey)>,
    /// new linkers
    append: Vec<(DidId, RKey)>,
}

impl LinkersPatch {
    /// decode a merge operand. legacy decodes the list into `append`.
    pub fn decode(bytes: &[u8]) -> Result<Self, LinkersOpError> {
        match bytes {
            [EXT_MARKER] => Err(LinkersOpError::MissingKind),
            [EXT_MARKER, kind, rest @ ..] => match ExtKind::from_byte(*kind) {
                Some(ExtKind::Patch) => {
                    let patch: LinkersPatch = _bincode_opts().deserialize(rest)?;
                    if !patch.remove.is_sorted() {
                        return Err(LinkersOpError::RemovesNotSorted);
                    }
                    Ok(patch)
                }
                None => Err(LinkersOpError::UnknownKind(*kind)),
            },
            _ => {
                let TargetLinkers(append) = _bincode_opts().deserialize(bytes)?;
                Ok(Self {
                    remove: vec![],
                    append,
                })
            }
        }
    }

    /// encode a merge operand
    ///
    /// if there are zero removes, we encode in the legacy format
    pub fn encode(&self) -> Vec<u8> {
        if self.remove.is_empty() {
            // bincode drops outer-newtype wrapping (TargetLinkers(...))
            return _bincode_opts().serialize(&self.append).unwrap();
        }
        let mut out = vec![EXT_MARKER, ExtKind::Patch as u8];
        debug_assert!(
            self.remove.is_sorted_by(|a, b| a < b),
            "removes must be sorted"
        );
        _bincode_opts().serialize_into(&mut out, self).unwrap();
        out
    }

    fn removes(&self, entry: &(DidId, RKey)) -> bool {
        self.remove.binary_search(entry).is_ok()
    }

    /// combine a patch into ours
    pub fn then(mut self, next: LinkersPatch) -> LinkersPatch {
        debug_assert!(
            self.remove.is_sorted_by(|a, b| a < b),
            "removes must be sorted"
        );
        if !next.remove.is_empty() {
            // blank any matching removes from our append list
            for entry in self.append.iter_mut() {
                if next.removes(entry) {
                    *entry = (DidId::empty(), RKey::empty());
                }
            }
            self.remove.extend(next.remove);
            self.remove.sort();
            self.remove.dedup();
        }
        self.append.extend(next.append);
        self
    }

    pub fn apply_to(self, base: &mut Vec<(DidId, RKey)>) {
        debug_assert!(
            self.remove.is_sorted_by(|a, b| a < b),
            "removes must be sorted"
        );
        if !self.remove.is_empty() {
            for entry in base.iter_mut() {
                if self.removes(entry) {
                    *entry = (DidId::empty(), RKey::empty());
                }
            }
        }
        base.extend(self.append);
    }
}

pub fn decode_base(bytes: &[u8]) -> Result<TargetLinkers, LinkersOpError> {
    if bytes.first() == Some(&EXT_MARKER) {
        return Err(LinkersOpError::BaseValueHasTag);
    }
    Ok(_bincode_opts().deserialize(bytes)?)
}

/// list of removals -> patch op
pub(super) fn remove_operand(remove: impl IntoIterator<Item = (DidId, RKey)>) -> Vec<u8> {
    let mut remove: Vec<_> = remove.into_iter().collect();
    remove.sort();
    remove.dedup();
    LinkersPatch {
        remove,
        append: vec![],
    }
    .encode()
}

/// merge operands down to base-form (plain TargetLinkers)
pub fn full_merge<'a>(
    existing: Option<&[u8]>,
    operands: impl IntoIterator<Item = &'a [u8]>,
) -> (Vec<u8>, Vec<(MergePart, LinkersOpError)>) {
    let mut failures = vec![];
    let mut linkers = match existing.map(decode_base) {
        None => vec![],
        Some(Ok(TargetLinkers(l))) => l,
        Some(Err(e)) => {
            failures.push((MergePart::Base, e));
            vec![]
        }
    };
    // fold operands together first so we only apply to a maybe-big base once
    let mut patch = LinkersPatch::default();
    for op in operands {
        match LinkersPatch::decode(op) {
            Ok(next) => patch = patch.then(next),
            Err(e) => failures.push((MergePart::Operand, e)),
        }
    }
    patch.apply_to(&mut linkers);
    (_bincode_opts().serialize(&linkers).unwrap(), failures)
}

pub(super) fn full_merge_op(
    key: &[u8],
    existing: Option<&[u8]>,
    operands: &MergeOperands,
) -> Option<Vec<u8>> {
    let (merged, failures) = full_merge(existing, operands);
    if !failures.is_empty() {
        // TODO: make this crash (data corruption) instead of just warn, when we're sure we are correct
        report_decode_failures(
            key,
            "full_merge",
            failures.iter().map(|(part, e)| (part.label(), e)),
        );
    }
    Some(merged)
}

/// fold operands together
pub fn partial_merge<'a>(
    operands: impl IntoIterator<Item = &'a [u8]>,
) -> Result<Vec<u8>, LinkersOpError> {
    let mut patch = LinkersPatch::default();
    for op in operands {
        patch = patch.then(LinkersPatch::decode(op)?);
    }
    Ok(patch.encode())
}

pub(super) fn partial_merge_op(
    key: &[u8],
    _existing: Option<&[u8]>,
    operands: &MergeOperands,
) -> Option<Vec<u8>> {
    partial_merge(operands)
        .inspect_err(|e| report_decode_failures(key, "partial_merge", [("partial", e)]))
        .ok() // None -> rocks leaves operands for full merge later
}

fn report_decode_failures<'e>(
    key: &[u8],
    stage: &'static str,
    failures: impl IntoIterator<Item = (&'static str, &'e LinkersOpError)>,
) {
    let mut totals: BTreeMap<(&'static str, &'static str), u64> = BTreeMap::new();
    let mut first = None;
    for (part, e) in failures {
        *totals.entry((part, e.kind_label())).or_default() += 1;
        first.get_or_insert(e);
    }
    let Some(first) = first else {
        return;
    };
    for (&(part, kind), &n) in &totals {
        counter!(
            "storage_rocksdb_merge_decode_failures_total",
            "part" => part,
            "kind" => kind,
        )
        .increment(n);
        warn!(
            ?key,
            stage,
            ?totals,
            first_error = %first,
            "target linkers merge found undecodable data"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::rocks_store::{_bincode_opts, TargetLinkers};

    fn l(did: u64, rkey: &str) -> (DidId, RKey) {
        (DidId(did), RKey(rkey.to_string()))
    }
    fn zeroed() -> (DidId, RKey) {
        l(0, "")
    }
    fn legacy(entries: &[(DidId, RKey)]) -> Vec<u8> {
        _bincode_opts()
            .serialize(&TargetLinkers(entries.to_vec()))
            .unwrap()
    }
    fn add(entry: (DidId, RKey)) -> LinkersPatch {
        LinkersPatch {
            remove: vec![],
            append: vec![entry],
        }
    }
    fn rm(entry: (DidId, RKey)) -> LinkersPatch {
        LinkersPatch {
            remove: vec![entry],
            append: vec![],
        }
    }
    fn round_trip(patch: LinkersPatch) -> LinkersPatch {
        LinkersPatch::decode(&patch.encode()).unwrap()
    }

    #[test]
    fn legacy_decodes_as_append_only_patch() {
        let entries = vec![l(1, "a"), zeroed(), l(2, "b")];
        let patch = LinkersPatch::decode(&legacy(&entries)).unwrap();
        assert_eq!(
            patch,
            LinkersPatch {
                remove: vec![],
                append: entries,
            }
        );
    }

    #[test]
    fn append_only_patch_encodes_as_legacy() {
        for entries in [
            vec![],
            vec![l(1, "a")],
            vec![l(1, "a"), zeroed(), l(2, "b")],
        ] {
            let patch = LinkersPatch {
                remove: vec![],
                append: entries.clone(),
            };
            assert_eq!(patch.encode(), legacy(&entries));
        }
    }

    #[test]
    fn patch_with_removes_encodes_tagged() {
        let patch = LinkersPatch {
            remove: vec![l(1, "a")],
            append: vec![l(2, "b")],
        };
        let bytes = patch.encode();
        assert_eq!(bytes[0], EXT_MARKER);
        assert_eq!(bytes[1], ExtKind::Patch as u8);
        assert_eq!(
            &bytes[2..],
            _bincode_opts().serialize(&patch).unwrap().as_slice()
        );
        assert_eq!(LinkersPatch::decode(&bytes).unwrap(), patch);
    }

    #[test]
    fn unknown_kind_is_an_error() {
        let err = LinkersPatch::decode(&[EXT_MARKER, 2, 0, 0]).unwrap_err();
        assert!(matches!(err, LinkersOpError::UnknownKind(2)), "{err:?}");
    }

    #[test]
    fn lone_marker_is_an_error() {
        let err = LinkersPatch::decode(&[EXT_MARKER]).unwrap_err();
        assert!(matches!(err, LinkersOpError::MissingKind), "{err:?}");
    }

    #[test]
    fn unsorted_removes_are_an_error() {
        let unsorted = LinkersPatch {
            remove: vec![l(2, "a"), l(1, "a")],
            append: vec![],
        };
        // hand-encoded: `encode` is for valid patches only
        let mut bytes = vec![EXT_MARKER, ExtKind::Patch as u8];
        bytes.extend(_bincode_opts().serialize(&unsorted).unwrap());
        let err = LinkersPatch::decode(&bytes).unwrap_err();
        assert!(matches!(err, LinkersOpError::RemovesNotSorted), "{err:?}");
    }

    #[test]
    fn remove_operand_sorts_and_dedups() {
        let bytes = remove_operand([l(2, "a"), l(1, "b"), l(2, "a"), l(1, "a")]);
        assert_eq!(
            LinkersPatch::decode(&bytes).unwrap(),
            LinkersPatch {
                remove: vec![l(1, "a"), l(1, "b"), l(2, "a")],
                append: vec![],
            }
        );
    }

    #[test]
    fn base_must_not_be_tagged() {
        let entries = vec![l(1, "a"), l(2, "b")];
        assert_eq!(decode_base(&legacy(&entries)).unwrap().0, entries);

        let tagged = rm(l(1, "a")).encode();
        let err = decode_base(&tagged).unwrap_err();
        assert!(matches!(err, LinkersOpError::BaseValueHasTag), "{err:?}");
    }

    #[test]
    fn then_keeps_removes_sorted_and_deduped() {
        let combined = rm(l(2, "a"))
            .then(rm(l(1, "b")))
            .then(rm(l(2, "a")))
            .then(rm(l(1, "a")));
        assert_eq!(combined.remove, vec![l(1, "a"), l(1, "b"), l(2, "a")]);

        // same removes in another order encode identically
        let other = rm(l(1, "a")).then(rm(l(2, "a"))).then(rm(l(1, "b")));
        assert_eq!(combined.encode(), other.encode());
    }

    #[test]
    fn then_zeroes_only_earlier_appends() {
        let combined = add(l(1, "a")).then(rm(l(1, "a"))).then(add(l(1, "a")));
        assert_eq!(
            combined,
            LinkersPatch {
                remove: vec![l(1, "a")],
                append: vec![zeroed(), l(1, "a")],
            }
        );
    }

    #[test]
    fn apply_zeroes_every_exact_match_in_place() {
        let mut base = vec![l(1, "a"), l(1, "b"), l(1, "a"), l(2, "a")];
        LinkersPatch {
            remove: vec![l(1, "a")],
            append: vec![l(3, "c")],
        }
        .apply_to(&mut base);
        // both duplicates zeroed; same did/other rkey and same rkey/other did untouched
        assert_eq!(
            base,
            vec![zeroed(), l(1, "b"), zeroed(), l(2, "a"), l(3, "c")]
        );
    }

    #[test]
    fn partial_merge_of_legacy_operands_is_byte_identical() {
        let ops = [legacy(&[l(1, "a")]), legacy(&[l(2, "b"), l(3, "c")])];
        let merged = partial_merge(ops.iter().map(Vec::as_slice)).unwrap();
        assert_eq!(merged, legacy(&[l(1, "a"), l(2, "b"), l(3, "c")]));
    }

    #[test]
    fn full_merge_of_legacy_is_byte_identical() {
        let ops = [legacy(&[l(2, "b")]), legacy(&[l(3, "c")])];

        let base = legacy(&[l(1, "a"), zeroed()]);
        let (merged, failures) = full_merge(Some(base.as_slice()), ops.iter().map(Vec::as_slice));
        assert!(failures.is_empty(), "{failures:?}");
        assert_eq!(merged, legacy(&[l(1, "a"), zeroed(), l(2, "b"), l(3, "c")]));

        let (merged, failures) = full_merge(None, ops.iter().map(Vec::as_slice));
        assert!(failures.is_empty(), "{failures:?}");
        assert_eq!(merged, legacy(&[l(2, "b"), l(3, "c")]));
    }

    #[test]
    fn full_merge_output_is_never_tagged() {
        let base = legacy(&[l(1, "a"), l(2, "b")]);
        let ops = [rm(l(1, "a")).encode(), add(l(3, "c")).encode()];
        let (merged, failures) = full_merge(Some(base.as_slice()), ops.iter().map(Vec::as_slice));
        assert!(failures.is_empty(), "{failures:?}");
        assert_ne!(merged[0], EXT_MARKER);
        assert_eq!(merged, legacy(&[zeroed(), l(2, "b"), l(3, "c")]));
    }

    #[test]
    fn full_merge_skips_undecodable_operands() {
        let base = legacy(&[l(1, "a")]);
        let ops = [
            legacy(&[l(2, "b")]),
            vec![EXT_MARKER, 9],
            legacy(&[l(3, "c")]),
        ];
        let (merged, failures) = full_merge(Some(base.as_slice()), ops.iter().map(Vec::as_slice));
        assert_eq!(merged, legacy(&[l(1, "a"), l(2, "b"), l(3, "c")]));
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert!(
            matches!(
                failures[0],
                (MergePart::Operand, LinkersOpError::UnknownKind(9))
            ),
            "{failures:?}"
        );
    }

    #[test]
    fn full_merge_drops_undecodable_base() {
        let ops = [legacy(&[l(2, "b")])];

        // u64-length marker with no length bytes after it
        let truncated = vec![253];
        let (merged, failures) =
            full_merge(Some(truncated.as_slice()), ops.iter().map(Vec::as_slice));
        assert_eq!(merged, legacy(&[l(2, "b")]));
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert!(
            matches!(failures[0], (MergePart::Base, LinkersOpError::Bincode(_))),
            "{failures:?}"
        );

        let tagged = rm(l(1, "a")).encode();
        let (merged, failures) = full_merge(Some(tagged.as_slice()), ops.iter().map(Vec::as_slice));
        assert_eq!(merged, legacy(&[l(2, "b")]));
        assert_eq!(failures.len(), 1, "{failures:?}");
        assert!(
            matches!(
                failures[0],
                (MergePart::Base, LinkersOpError::BaseValueHasTag)
            ),
            "{failures:?}"
        );
    }

    #[test]
    fn partial_merge_refuses_undecodable_operands() {
        let ops = [legacy(&[l(1, "a")]), vec![EXT_MARKER, 9]];
        let err = partial_merge(ops.iter().map(Vec::as_slice)).unwrap_err();
        assert!(matches!(err, LinkersOpError::UnknownKind(9)), "{err:?}");
    }

    /// every add/remove sequence up to `MAX_LEN` ops over a small alphabet (so
    /// duplicates, re-adds, and near-miss matches are common), checked against
    /// the existing in-place `TargetLinkers::remove_linker` semantics, through
    /// every grouping rocks could use to combine the operands.
    #[test]
    fn matches_existing_semantics_exhaustively() {
        const MAX_LEN: usize = 4;

        #[derive(Debug, Clone, Copy)]
        enum Op {
            Add(usize),
            Rm(usize),
        }

        // same did/other rkey and same rkey/other did must not match each other
        let alphabet = [l(1, "a"), l(1, "b"), l(2, "a")];
        let all_ops: Vec<Op> = (0..alphabet.len())
            .flat_map(|i| [Op::Add(i), Op::Rm(i)])
            .collect();

        let mut sequences: Vec<Vec<Op>> = vec![vec![]];
        let mut frontier: Vec<Vec<Op>> = vec![vec![]];
        for _ in 0..MAX_LEN {
            frontier = frontier
                .iter()
                .flat_map(|seq| {
                    all_ops.iter().map(move |op| {
                        let mut next = seq.clone();
                        next.push(*op);
                        next
                    })
                })
                .collect();
            sequences.extend(frontier.iter().cloned());
        }

        let bases = [
            vec![],
            vec![l(1, "a")],
            vec![l(1, "a"), l(1, "b"), l(1, "a")],
            vec![zeroed(), l(2, "a")],
        ];

        let to_patch = |op: &Op| match *op {
            Op::Add(i) => add(alphabet[i].clone()),
            Op::Rm(i) => rm(alphabet[i].clone()),
        };
        let fold = |ops: &[Op]| {
            ops.iter()
                .map(to_patch)
                .fold(LinkersPatch::default(), LinkersPatch::then)
        };
        let applied = |base: &[(DidId, RKey)], patch: LinkersPatch| {
            let mut linkers = base.to_vec();
            patch.apply_to(&mut linkers);
            linkers
        };

        for base in bases.iter().map(Vec::as_slice) {
            let base_bytes = (!base.is_empty()).then(|| legacy(base));
            for seq in sequences.iter().map(Vec::as_slice) {
                let expected = {
                    let mut linkers = TargetLinkers(base.to_vec());
                    for op in seq {
                        match *op {
                            Op::Add(i) => linkers.0.push(alphabet[i].clone()),
                            Op::Rm(i) => {
                                let (did, rkey) = &alphabet[i];
                                linkers.remove_linker(did, rkey);
                            }
                        }
                    }
                    linkers.0
                };
                let ctx = format!("base={base:?} seq={seq:?}");

                assert_eq!(applied(base, fold(seq)), expected, "left fold, {ctx}");

                let right = seq
                    .iter()
                    .rev()
                    .fold(LinkersPatch::default(), |acc, op| to_patch(op).then(acc));
                assert_eq!(applied(base, right), expected, "right fold, {ctx}");

                let encoded: Vec<Vec<u8>> = seq.iter().map(|op| to_patch(op).encode()).collect();
                let (merged, failures) =
                    full_merge(base_bytes.as_deref(), encoded.iter().map(Vec::as_slice));
                assert!(
                    failures.is_empty(),
                    "full merge failures {failures:?}, {ctx}"
                );
                assert_eq!(
                    decode_base(&merged).unwrap().0,
                    expected,
                    "full merge, {ctx}"
                );

                for k in 0..=seq.len() {
                    let split = round_trip(fold(&seq[..k])).then(round_trip(fold(&seq[k..])));
                    assert_eq!(applied(base, split), expected, "split at {k}, {ctx}");

                    let partial = partial_merge(encoded[..k].iter().map(Vec::as_slice)).unwrap();
                    let rest = std::iter::once(partial.as_slice())
                        .chain(encoded[k..].iter().map(Vec::as_slice));
                    let (merged, failures) = full_merge(base_bytes.as_deref(), rest);
                    assert!(
                        failures.is_empty(),
                        "failures {failures:?}, partial at {k}, {ctx}"
                    );
                    assert_eq!(
                        decode_base(&merged).unwrap().0,
                        expected,
                        "partial at {k} then full, {ctx}"
                    );
                }
            }
        }
    }

    /// through a real rocksdb: reads that merge from the memtable and from
    /// ssts, flushes that partial-merge (or decline to), and a compaction that
    /// full-merges everything down into the base.
    #[test]
    fn rocksdb_end_to_end() {
        use rocksdb::{BottommostLevelCompaction, CompactOptions, Options, DB};

        let dir = tempfile::tempdir().unwrap();
        let mut opts = Options::default();
        opts.create_if_missing(true);
        // only our explicit flushes and compactions, so we know which merge runs when
        opts.set_disable_auto_compactions(true);
        opts.set_merge_operator("merge_op_extend_did_ids", full_merge_op, partial_merge_op);
        let db = DB::open(&opts, dir.path()).unwrap();

        let key = b"some target";
        let read = |db: &DB| decode_base(&db.get(key).unwrap().unwrap()).unwrap().0;
        // entry counts of each sst, oldest first
        let file_entries = |db: &DB| {
            let mut files = db.live_files().unwrap();
            files.sort_by(|a, b| a.name.cmp(&b.name));
            files.iter().map(|f| f.num_entries).collect::<Vec<_>>()
        };

        // a plain base value in an sst, like every existing value
        db.put(key, legacy(&[l(1, "a"), l(1, "b"), l(1, "a")]))
            .unwrap();
        db.flush().unwrap();
        assert_eq!(file_entries(&db), vec![1]);

        // legacy-format adds mixed with a patch remove, all in the memtable
        db.merge(key, legacy(&[l(2, "c")])).unwrap();
        db.merge(key, rm(l(1, "a")).encode()).unwrap();
        db.merge(key, legacy(&[l(1, "a")])).unwrap();
        let expected = vec![zeroed(), l(1, "b"), zeroed(), l(2, "c"), l(1, "a")];
        assert_eq!(read(&db), expected, "merged from memtable");

        // no base in the memtable, so the flush partial-merges the three operands into one
        db.flush().unwrap();
        assert_eq!(file_entries(&db), vec![1, 1], "partial merge at flush");
        assert_eq!(read(&db), expected, "merged from ssts");

        // an undecodable operand: the flush's partial merge declines, keeping both operands
        db.merge(key, [EXT_MARKER, 9]).unwrap();
        db.merge(key, legacy(&[l(3, "d")])).unwrap();
        db.flush().unwrap();
        assert_eq!(file_entries(&db), vec![1, 1, 2], "declined partial merge");
        let mut expected = expected;
        expected.push(l(3, "d"));
        assert_eq!(read(&db), expected, "full merge skips the bad operand");

        // compaction full-merges everything down to one plain value
        // (forced, or rocks just moves the files down to the bottom level untouched)
        let mut compact_opts = CompactOptions::default();
        compact_opts.set_bottommost_level_compaction(BottommostLevelCompaction::Force);
        db.compact_range_opt(None::<&[u8]>, None::<&[u8]>, &compact_opts);
        assert_eq!(file_entries(&db), vec![1], "full merge at compaction");
        assert_eq!(db.get(key).unwrap().unwrap(), legacy(&expected));
    }
}
