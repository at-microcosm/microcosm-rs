use bincode::Options as _;
use metrics::counter;
use rocksdb::MergeOperands;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ops::Range;
use tracing::warn;

use crate::storage::rocks_linkers_walk::for_each_linker;
use crate::storage::rocks_store::{_bincode_opts, DidId, RKey, TargetLinkers};

/// never used to start a bincode varint (reserved, so, slight future danger,
/// but i think our bincode version is no longer developed)
const EXT_MARKER: u8 = 255; // 254 is also never used here (u128)

/// raw deleted entry in stored linkers list
///
/// (the place in the list must be kept for stable client paging)
///
/// bincode encodes this as 0x0000: did_id=0, and empty string len-prefix=0
const ZEROED_LINKER: [u8; 2] = [0, 0];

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

/// serialized list with indexes from a scan
struct ScannedBase<'a> {
    bytes: &'a [u8],
    len: u64,
    /// length prefix (bincode's number of items in the vec) is varint
    length_prefix_len: usize,
    /// in-order list of ranges containing links being removed
    to_be_removed: Vec<Range<usize>>,
}

impl<'a> ScannedBase<'a> {
    fn scan(bytes: &'a [u8], patch: &LinkersPatch) -> Result<Self, LinkersOpError> {
        if bytes.first() == Some(&EXT_MARKER) {
            return Err(LinkersOpError::BaseValueHasTag);
        }
        let mut rest = bytes;
        // explicitly decode the bincode vec-len prefix
        let len: u64 = _bincode_opts().deserialize_from(&mut rest)?;
        // and save how far we advanced as the length prefix's own varint len
        // as our first offset
        let length_prefix_len = bytes.len() - rest.len();

        let mut to_be_removed = vec![];
        let mut current_entry_idx = length_prefix_len;
        for_each_linker(bytes, |did_id, rkey| {
            let entry_end_idx = rkey.as_ptr() as usize - bytes.as_ptr() as usize + rkey.len(); // we do some pointer math
            if patch.removes_raw(did_id, rkey) {
                to_be_removed.push(current_entry_idx..entry_end_idx);
            }
            current_entry_idx = entry_end_idx;
        })?;
        Ok(Self {
            bytes,
            len,
            length_prefix_len,
            to_be_removed,
        })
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

    fn removes(&self, (did_id, RKey(rkey)): &(DidId, RKey)) -> bool {
        self.removes_raw(*did_id, rkey.as_bytes())
    }

    fn removes_raw(&self, did_id: DidId, rkey: &[u8]) -> bool {
        self.remove
            .binary_search_by(|(d, RKey(r))| d.cmp(&did_id).then_with(|| r.as_bytes().cmp(rkey)))
            .is_ok()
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

    #[cfg(test)]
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

    pub fn write_onto(self, base: Option<ScannedBase>) -> Vec<u8> {
        let Some(base) = base else {
            return _bincode_opts().serialize(&self.append).unwrap();
        };
        let appended_size = _bincode_opts().serialized_size(&self.append).unwrap() as usize;
        let mut out = Vec::with_capacity(base.bytes.len() + appended_size);
        let new_list_len = base.len + self.append.len() as u64;
        // bincode writes the vec's length prefix first,
        _bincode_opts()
            .serialize_into(&mut out, &new_list_len)
            .unwrap();
        let mut copy_idx = base.length_prefix_len;
        for entry in base.to_be_removed {
            // copy things before the removal,
            out.extend_from_slice(&base.bytes[copy_idx..entry.start]);
            // put a zero in its place
            out.extend_from_slice(&ZEROED_LINKER);
            // advance our base cursor past the one we're removing
            copy_idx = entry.end;
        }
        // all removals applied, copy any remaining tail
        out.extend_from_slice(&base.bytes[copy_idx..]);
        // and then put the new links on the end
        for entry in &self.append {
            _bincode_opts().serialize_into(&mut out, entry).unwrap();
        }
        out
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
    // fold operands together first so we only apply to a maybe-big base once
    let mut patch = LinkersPatch::default();
    for op in operands {
        match LinkersPatch::decode(op) {
            Ok(next) => patch = patch.then(next),
            Err(e) => failures.push((MergePart::Operand, e)),
        }
    }
    let base = existing
        .map(|bytes| ScannedBase::scan(bytes, &patch))
        .transpose()
        .unwrap_or_else(|e| {
            failures.push((MergePart::Base, e));
            None
        });
    (patch.write_onto(base), failures)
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

    /// the decode/apply/serialize full merge that the byte-level one replaced
    fn reference_full_merge<'a>(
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

    /// (part, error kind) of each failure, in a stable order
    fn failure_kinds(
        failures: &[(MergePart, LinkersOpError)],
    ) -> Vec<(&'static str, &'static str)> {
        let mut kinds: Vec<_> = failures
            .iter()
            .map(|(part, e)| (part.label(), e.kind_label()))
            .collect();
        kinds.sort();
        kinds
    }

    /// full_merge's bytes and failures equal the reference's; returns the merged bytes
    #[track_caller]
    fn assert_matches_reference(existing: Option<&[u8]>, operands: &[&[u8]], ctx: &str) -> Vec<u8> {
        let (merged, failures) = full_merge(existing, operands.iter().copied());
        let (expected, expected_failures) =
            reference_full_merge(existing, operands.iter().copied());
        assert_eq!(merged, expected, "merged bytes, {ctx}");
        assert_eq!(
            failure_kinds(&failures),
            failure_kinds(&expected_failures),
            "failures, {ctx}"
        );
        merged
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
                let ops: Vec<&[u8]> = encoded.iter().map(Vec::as_slice).collect();
                assert_matches_reference(base_bytes.as_deref(), &ops, &ctx);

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
                    let ops: Vec<&[u8]> = std::iter::once(partial.as_slice())
                        .chain(encoded[k..].iter().map(Vec::as_slice))
                        .collect();
                    assert_matches_reference(
                        base_bytes.as_deref(),
                        &ops,
                        &format!("partial at {k}, {ctx}"),
                    );
                }
            }
        }
    }

    #[test]
    fn byte_merge_zeroes_removed_entries_in_place() {
        let base = [l(1, "a"), l(2, "b"), l(3, "c"), l(4, "d"), l(5, "e")];
        let base_bytes = legacy(&base);
        type List = Vec<(DidId, RKey)>;
        // (name, removes, expected)
        let cases: [(&str, List, List); 5] = [
            (
                "first",
                vec![l(1, "a")],
                vec![zeroed(), l(2, "b"), l(3, "c"), l(4, "d"), l(5, "e")],
            ),
            (
                "last",
                vec![l(5, "e")],
                vec![l(1, "a"), l(2, "b"), l(3, "c"), l(4, "d"), zeroed()],
            ),
            (
                "adjacent",
                vec![l(2, "b"), l(3, "c")],
                vec![l(1, "a"), zeroed(), zeroed(), l(4, "d"), l(5, "e")],
            ),
            (
                "all",
                base.to_vec(),
                vec![zeroed(), zeroed(), zeroed(), zeroed(), zeroed()],
            ),
            (
                "no match",
                vec![l(1, "b"), l(2, "a"), l(9, "e")],
                base.to_vec(),
            ),
        ];
        for (name, removes, expected) in cases {
            let op = remove_operand(removes);
            let merged = assert_matches_reference(Some(&base_bytes), &[&op], name);
            assert_eq!(merged, legacy(&expected), "{name}");
        }
    }

    #[test]
    fn byte_merge_zeroes_every_duplicate() {
        let base = legacy(&[l(1, "a"), l(2, "x"), l(1, "a"), zeroed(), l(1, "a")]);
        let op = remove_operand([l(1, "a")]);
        let merged = assert_matches_reference(Some(&base), &[&op], "duplicates");
        assert_eq!(
            merged,
            legacy(&[zeroed(), l(2, "x"), zeroed(), zeroed(), zeroed()])
        );
    }

    #[test]
    fn byte_merge_across_varint_widths() {
        let long = |n| "x".repeat(n);
        let base = vec![
            l(250, "a"),
            l(251, "a"),
            l(u16::MAX as u64, &long(250)),
            l(u16::MAX as u64 + 1, &long(251)),
            l(u32::MAX as u64, &long(70_000)),
            l(u32::MAX as u64 + 1, "b"),
            l(u64::MAX, "c"),
            zeroed(),
        ];
        let base_bytes = legacy(&base);
        // remove every other entry, so copied runs and zeroed entries alternate
        // across each width boundary
        for parity in [0, 1] {
            let removes: Vec<_> = base
                .iter()
                .skip(parity)
                .step_by(2)
                .filter(|(did_id, _)| !did_id.is_empty())
                .cloned()
                .collect();
            let op = remove_operand(removes);
            let adds = legacy(&[l(251, &long(251)), l(u64::MAX, "d")]);
            assert_matches_reference(
                Some(&base_bytes),
                &[&op, &adds],
                &format!("parity {parity}"),
            );
        }
    }

    #[test]
    fn byte_merge_orders_rkeys_by_bytes() {
        // byte order differs from char-ish intuition: 'Z' < 'a' < 'é' < '🦋'
        let rkeys = ["", "Z", "a", "aa", "b", "é", "ée", "🦋", "🦋a"];
        let base: Vec<_> = rkeys.iter().map(|r| l(7, r)).collect();
        let base_bytes = legacy(&base);
        for remove in rkeys {
            let op = remove_operand([l(7, remove)]);
            let merged = assert_matches_reference(Some(&base_bytes), &[&op], remove);
            let expected: Vec<_> = rkeys
                .iter()
                .map(|r| if *r == remove { zeroed() } else { l(7, r) })
                .collect();
            assert_eq!(merged, legacy(&expected), "remove {remove:?}");
        }
        // several at once, through one sorted remove list
        let op = remove_operand([l(7, "🦋"), l(7, "Z"), l(7, "é")]);
        assert_matches_reference(Some(&base_bytes), &[&op], "several");
    }

    #[test]
    fn byte_merge_grows_the_length_prefix() {
        // 250 entries is a 1-byte length prefix; 251 needs 3 bytes. and
        // 65535 -> 65536 crosses from 3 bytes to 5.
        for n in [250, 65_535] {
            let base: Vec<_> = (0..n).map(|i| l(i + 1, "a")).collect();
            let base_bytes = legacy(&base);
            let add = legacy(&[l(1, "b")]);
            let rm = remove_operand([l(1, "a")]);
            let merged = assert_matches_reference(Some(&base_bytes), &[&add, &rm], &format!("{n}"));
            assert!(merged.len() > base_bytes.len(), "{n}");
            assert_eq!(decode_base(&merged).unwrap().0.len() as u64, n + 1, "{n}");
        }
    }

    #[test]
    fn byte_merge_bases_with_nothing_to_copy() {
        let adds = legacy(&[l(1, "a"), l(2, "b")]);
        let rm = remove_operand([l(1, "a")]);
        for (name, base) in [("no base", None), ("empty list", Some(legacy(&[])))] {
            for ops in [vec![], vec![adds.as_slice()], vec![adds.as_slice(), &rm]] {
                assert_matches_reference(
                    base.as_deref(),
                    &ops,
                    &format!("{name}, {} ops", ops.len()),
                );
            }
        }
    }

    #[test]
    fn byte_merge_matches_reference_on_bad_bases() {
        let good = legacy(&[l(1, "abc"), l(300, "defg")]);
        assert_eq!(good[0], 2);
        let truncated = good[..good.len() - 1].to_vec();
        let trailing = [good.as_slice(), &[0u8]].concat();
        let overlong = [&[3u8], &good[1..]].concat();
        let tagged = rm(l(1, "abc")).encode();
        let adds = legacy(&[l(5, "x")]);
        let remove = remove_operand([l(1, "abc")]);
        for (name, base) in [
            ("empty bytes", vec![]),
            ("truncated", truncated),
            ("trailing", trailing),
            ("overlong", overlong),
            ("tagged", tagged),
        ] {
            let (merged, failures) = full_merge(Some(&base), [adds.as_slice(), &remove]);
            assert_eq!(merged, legacy(&[l(5, "x")]), "{name}");
            assert!(
                matches!(failures.as_slice(), [(MergePart::Base, _)]),
                "{name}: {failures:?}"
            );
            assert_matches_reference(Some(&base), &[&adds, &remove], name);
        }
    }

    #[test]
    fn byte_merge_matches_reference_random() {
        use rand::{rngs::StdRng, Rng, SeedableRng};
        let rkeys = ["", "a", "b", "é", "🦋", "3lbmpqzksnc2t"];
        let mut rng = StdRng::seed_from_u64(0xb17e);
        let entry = |rng: &mut StdRng| {
            if rng.random_bool(0.1) {
                zeroed()
            } else {
                let did = [1, 2, 250, 251, 70_000][rng.random_range(0..5)];
                l(did, rkeys[rng.random_range(0..rkeys.len())])
            }
        };
        for i in 0..1_000 {
            let base: Vec<_> = (0..rng.random_range(0..40))
                .map(|_| entry(&mut rng))
                .collect();
            let base_bytes = rng.random_bool(0.9).then(|| legacy(&base));
            let ops: Vec<Vec<u8>> = (0..rng.random_range(0..6))
                .map(|_| {
                    let n = rng.random_range(1..4);
                    let entries: Vec<_> = (0..n).map(|_| entry(&mut rng)).collect();
                    if rng.random_bool(0.5) {
                        legacy(&entries)
                    } else {
                        remove_operand(entries.into_iter().filter(|(d, _)| !d.is_empty()))
                    }
                })
                .collect();
            let ops: Vec<&[u8]> = ops.iter().map(Vec::as_slice).collect();
            assert_matches_reference(base_bytes.as_deref(), &ops, &format!("case {i}"));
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
