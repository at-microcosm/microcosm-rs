//! optimized backlinks list handling

use bincode::Options as _;
use fixedbitset::FixedBitSet;
use serde::de::{DeserializeSeed, Deserializer, SeqAccess, Visitor};
use std::collections::HashSet;

use crate::storage::rocks_store::{_bincode_opts, DidId};

/// threshold for using bitset instead of hashset for distinct ids.
///
/// over ~one list entry per this-many-bits of did-id space, bitset wins
const BITSET_BITS_PER_ENTRY: u64 = 1024;

#[derive(Debug, thiserror::Error)]
pub enum LinkersWalkError {
    #[error("bincode: {0}")]
    Bincode(#[from] bincode::Error),
    #[error("did-id ({did_id:?}) greater than highest known ({max_known_did_id:?})")]
    DidIdOutOfRange {
        did_id: DidId,
        max_known_did_id: DidId,
    },
}

impl LinkersWalkError {
    pub fn kind_label(&self) -> &'static str {
        match self {
            Self::Bincode(_) => "bincode",
            Self::DidIdOutOfRange { .. } => "did_id_out_of_range",
        }
    }
}

#[derive(Debug, Default, PartialEq)]
pub struct LinkerCounts {
    pub alive: u64,
    /// deleted entries (zeroed in place)
    pub gone: u64,
}

impl LinkerCounts {
    fn record(&mut self, did_id: DidId) {
        if did_id.is_empty() {
            self.gone += 1;
        } else {
            self.alive += 1;
        }
    }
}

/// visit all linkers without decoding them
pub fn for_each_linker<'a>(
    bytes: &'a [u8],
    f: impl FnMut(DidId, &'a [u8]),
) -> Result<(), LinkersWalkError> {
    Ok(_bincode_opts().deserialize_seed(EachLinker(f), bytes)?)
}

pub fn count(bytes: &[u8]) -> Result<LinkerCounts, LinkersWalkError> {
    let mut counts = LinkerCounts::default();
    for_each_linker(bytes, |did_id, _| counts.record(did_id))?;
    Ok(counts)
}

/// `max_did_id`: for large lists, we need to allocate a bitset sized by the
/// current possible set of ids.
pub fn count_and_distinct(
    bytes: &[u8],
    max_did_id: DidId,
) -> Result<(LinkerCounts, u64), LinkersWalkError> {
    // check the list's length (yay prefixes) up front
    let len: u64 = _bincode_opts().allow_trailing_bytes().deserialize(bytes)?;
    let mut counts = LinkerCounts::default();
    let mut distinct = DistinctDids::new(len, max_did_id);
    for_each_linker(bytes, |did_id, _| {
        counts.record(did_id);
        distinct.observe(did_id);
    })?;
    Ok((counts, distinct.finish()?))
}

/// deserialize each linker to (did_id, rkey (borrowed bytes))
struct EachLinker<F>(F);

impl<'de, F: FnMut(DidId, &'de [u8])> Visitor<'de> for EachLinker<F> {
    type Value = ();
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("list of linkers")
    }
    fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> Result<(), A::Error> {
        while let Some((did_id, rkey)) = seq.next_element::<(DidId, &'de [u8])>()? {
            (self.0)(did_id, rkey);
        }
        Ok(())
    }
}

impl<'de, F: FnMut(DidId, &'de [u8])> DeserializeSeed<'de> for EachLinker<F> {
    type Value = ();
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_seq(self)
    }
}

enum DistinctDids {
    Small(HashSet<DidId>),
    Big {
        bitset: FixedBitSet,
        max_known_did_id: DidId,
        out_of_range: Option<DidId>,
    },
}

impl DistinctDids {
    fn new(len: u64, max_known_did_id: DidId) -> Self {
        if len.saturating_mul(BITSET_BITS_PER_ENTRY) < max_known_did_id.0 {
            Self::Small(HashSet::with_capacity(len as usize))
        } else {
            Self::Big {
                bitset: FixedBitSet::with_capacity(max_known_did_id.0 as usize + 1),
                max_known_did_id,
                out_of_range: None,
            }
        }
    }
    fn observe(&mut self, did_id: DidId) {
        if did_id.is_empty() {
            return;
        }
        match self {
            Self::Small(hashset) => {
                hashset.insert(did_id);
            }
            Self::Big {
                bitset,
                max_known_did_id,
                out_of_range,
            } => {
                if did_id > *max_known_did_id {
                    out_of_range.get_or_insert(did_id);
                } else {
                    bitset.insert(did_id.0 as usize);
                }
            }
        }
    }
    fn finish(self) -> Result<u64, LinkersWalkError> {
        Ok(match self {
            Self::Small(hashset) => hashset.len() as u64,
            Self::Big {
                bitset,
                max_known_did_id,
                out_of_range,
            } => {
                if let Some(did_id_over) = out_of_range {
                    return Err(LinkersWalkError::DidIdOutOfRange {
                        did_id: did_id_over,
                        max_known_did_id,
                    });
                }
                bitset.count_ones(..) as u64
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::rocks_store::{RKey, TargetLinkers};
    use rand::{rngs::StdRng, Rng, SeedableRng};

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
    fn oracle(entries: &[(DidId, RKey)]) -> (LinkerCounts, u64) {
        let linkers = TargetLinkers(entries.to_vec());
        let (alive, gone) = linkers.count();
        (LinkerCounts { alive, gone }, linkers.count_distinct_dids())
    }
    /// the highest did id in the list
    fn highest(entries: &[(DidId, RKey)]) -> DidId {
        entries
            .iter()
            .map(|(did_id, _)| *did_id)
            .max()
            .unwrap_or(DidId(0))
    }
    /// a `max_did_id` that picks the small (HashSet) strategy for this list
    fn small_max(entries: &[(DidId, RKey)]) -> DidId {
        let sparse = DidId(entries.len() as u64 * BITSET_BITS_PER_ENTRY + 1);
        let max = sparse.max(highest(entries));
        assert!(matches!(
            DistinctDids::new(entries.len() as u64, max),
            DistinctDids::Small(_)
        ));
        max
    }
    /// the smallest `max_did_id` covering the list, if it picks the bitset
    fn big_max(entries: &[(DidId, RKey)]) -> DidId {
        let max = highest(entries);
        assert!(
            matches!(
                DistinctDids::new(entries.len() as u64, max),
                DistinctDids::Big { .. }
            ),
            "list too sparse for the bitset: {} entries, max id {max:?}",
            entries.len()
        );
        max
    }

    #[test]
    fn for_each_linker_yields_every_entry_in_order() {
        let long = |n| "x".repeat(n);
        let entries = vec![
            l(1, "3lbmpqzksnc2t"),
            zeroed(),
            // did ids at each varint width boundary
            l(250, "a"),
            l(251, "a"),
            l(u16::MAX as u64, "a"),
            l(u16::MAX as u64 + 1, "a"),
            l(u32::MAX as u64, "a"),
            l(u32::MAX as u64 + 1, "a"),
            l(u64::MAX, "a"),
            // rkey lengths across the length prefix's width boundary
            l(2, ""),
            l(2, &long(250)),
            l(2, &long(251)),
            l(2, &long(70_000)),
            l(3, "é🦋"),
            l(1, "3lbmpqzksnc2t"),
        ];
        let bytes = legacy(&entries);

        let mut seen = vec![];
        for_each_linker(&bytes, |did_id, rkey| seen.push((did_id, rkey.to_vec()))).unwrap();
        let expected: Vec<_> = entries
            .iter()
            .map(|(did_id, RKey(rkey))| (*did_id, rkey.as_bytes().to_vec()))
            .collect();
        assert_eq!(seen, expected);
    }

    #[test]
    fn empty_list() {
        let bytes = legacy(&[]);
        for_each_linker(&bytes, |did_id, _| panic!("no entries, got {did_id:?}")).unwrap();
        assert_eq!(count(&bytes).unwrap(), LinkerCounts::default());
        for max in [0, 1, 45_000_000].map(DidId) {
            assert_eq!(
                count_and_distinct(&bytes, max).unwrap(),
                (LinkerCounts::default(), 0),
                "max {max:?}"
            );
        }
    }

    #[test]
    fn counts_match_target_linkers() {
        let lists = [
            vec![l(1, "a")],
            vec![zeroed()],
            vec![zeroed(), zeroed()],
            vec![l(1, "a"), l(1, "b"), l(1, "a")],
            vec![
                l(1, "a"),
                zeroed(),
                l(2, "a"),
                zeroed(),
                l(1, "c"),
                l(3, "a"),
            ],
            vec![l(5, "a"), l(4, "a"), l(3, "a"), l(2, "a"), l(1, "a")],
        ];
        for entries in &lists {
            let bytes = legacy(entries);
            let expected = oracle(entries);
            assert_eq!(count(&bytes).unwrap(), expected.0, "count, {entries:?}");
            for (strategy, max) in [("small", small_max(entries)), ("big", big_max(entries))] {
                assert_eq!(
                    count_and_distinct(&bytes, max).unwrap(),
                    expected,
                    "{strategy}, max {max:?}, {entries:?}"
                );
            }
        }
    }

    #[test]
    fn counts_match_target_linkers_random() {
        let mut rng = StdRng::seed_from_u64(0x5eed);
        for _ in 0..500 {
            let len = rng.random_range(0..200);
            let id_space = rng.random_range(1..400);
            let entries: Vec<_> = (0..len)
                .map(|i| {
                    if rng.random_bool(0.2) {
                        zeroed()
                    } else {
                        l(rng.random_range(1..=id_space), &i.to_string())
                    }
                })
                .collect();
            let bytes = legacy(&entries);
            let expected = oracle(&entries);
            assert_eq!(count(&bytes).unwrap(), expected.0, "count, {entries:?}");

            let max = small_max(&entries);
            assert_eq!(
                count_and_distinct(&bytes, max).unwrap(),
                expected,
                "small, max {max:?}, {entries:?}"
            );
            // sparse short lists can't use the bitset; the threshold test covers the choice
            let max = highest(&entries);
            if let DistinctDids::Big { .. } = DistinctDids::new(len, max) {
                assert_eq!(
                    count_and_distinct(&bytes, max).unwrap(),
                    expected,
                    "big, max {max:?}, {entries:?}"
                );
            }
        }
    }

    #[test]
    fn strategy_threshold() {
        let small = |len, max| matches!(DistinctDids::new(len, DidId(max)), DistinctDids::Small(_));
        assert!(small(1, BITSET_BITS_PER_ENTRY + 1));
        assert!(!small(1, BITSET_BITS_PER_ENTRY));
        assert!(small(10, 10 * BITSET_BITS_PER_ENTRY + 1));
        assert!(!small(10, 10 * BITSET_BITS_PER_ENTRY));
        assert!(!small(0, 0));
        assert!(small(0, 1));
        // no overflow on absurd lengths
        assert!(!small(u64::MAX, 45_000_000));
    }

    #[test]
    fn bitset_rejects_did_ids_past_max() {
        let entries = [l(1, "a"), l(7, "a"), l(3, "a"), l(9, "a"), zeroed()];
        let bytes = legacy(&entries);
        let max = DidId(6);
        assert!(matches!(
            DistinctDids::new(entries.len() as u64, max),
            DistinctDids::Big { .. }
        ));
        let err = count_and_distinct(&bytes, max).unwrap_err();
        assert!(
            matches!(
                err,
                LinkersWalkError::DidIdOutOfRange {
                    did_id: DidId(7),
                    max_known_did_id: DidId(6)
                }
            ),
            "{err:?}"
        );
        // max itself is in range
        assert_eq!(
            count_and_distinct(&bytes, DidId(9)).unwrap(),
            (LinkerCounts { alive: 4, gone: 1 }, 4)
        );
    }

    #[test]
    fn malformed_bytes_are_errors() {
        let bytes = legacy(&[l(1, "abc"), l(300, "defg")]);
        let truncated = &bytes[..bytes.len() - 1];
        let trailing = [bytes.as_slice(), &[0u8]].concat();
        // more entries claimed than present
        assert_eq!(bytes[0], 2);
        let overlong = [&[3u8], &bytes[1..]].concat();
        // a merge operand patch is never a stored value
        let tagged = [255u8, 1, 0, 0];

        let cases: [(&str, &[u8]); 5] = [
            ("empty", &[]),
            ("truncated", truncated),
            ("trailing", &trailing),
            ("overlong", &overlong),
            ("tagged", &tagged),
        ];
        for (name, bad) in cases {
            assert!(
                matches!(count(bad), Err(LinkersWalkError::Bincode(_))),
                "count, {name}"
            );
            for max in [1, 300, 45_000_000].map(DidId) {
                assert!(
                    matches!(
                        count_and_distinct(bad, max),
                        Err(LinkersWalkError::Bincode(_))
                    ),
                    "count_and_distinct, {name}, max {max:?}"
                );
            }
        }
    }
}
