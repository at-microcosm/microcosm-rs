//! read-path timings for one huge backlinks list, around the size of
//! bsky.app's follows (~287 MB, ~14.7M entries)
//!
//! ```sh
//! cargo test --release --test linkers_read_bench -- --ignored --nocapture --test-threads=1
//! ```
//!
//! env overrides: `BENCH_ENTRIES`, `BENCH_MAX_DID_ID`, `BENCH_DELETED_PCT`,
//! `BENCH_REPS`, `BENCH_MERGE_OPS`
#![cfg(feature = "rocks")]

use bincode::Options as _;
use constellation::storage::rocks_linkers_merge_op::full_merge;
use constellation::storage::rocks_linkers_walk;
use constellation::storage::rocks_store::{_bincode_opts, DidId, RKey, TargetLinkers};
use fixedbitset::FixedBitSet;
use rand::{rngs::StdRng, Rng, SeedableRng};
use roaring::{RoaringBitmap, RoaringTreemap};
use std::collections::HashSet;
use std::hint::black_box;
use std::str::FromStr;
use std::time::{Duration, Instant};

// same allocator as the service: it dominates decode and drop times
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

type Entry = (DidId, RKey);

struct Config {
    entries: usize,
    max_did_id: u64,
    deleted_pct: u32,
    reps: usize,
    merge_ops: usize,
}

impl Config {
    fn from_env() -> Self {
        Self {
            entries: env_or("BENCH_ENTRIES", 14_700_000),
            max_did_id: env_or("BENCH_MAX_DID_ID", 45_000_000),
            deleted_pct: env_or("BENCH_DELETED_PCT", 10),
            reps: env_or("BENCH_REPS", 3),
            merge_ops: env_or("BENCH_MERGE_OPS", 721),
        }
    }
}

fn env_or<T: FromStr>(name: &str, default: T) -> T {
    match std::env::var(name) {
        Ok(s) => s
            .parse()
            .unwrap_or_else(|_| panic!("could not parse {name}={s:?}")),
        Err(std::env::VarError::NotPresent) => default,
        Err(e) => panic!("{name}: {e}"),
    }
}

/// how did ids are spread through the list
#[derive(Debug, Clone, Copy)]
enum DidLayout {
    /// any account, uniformly at random: the worst case for locality
    Uniform,
    /// mostly accounts created around the time of the link (ids are assigned
    /// in first-seen order, and lists are in append order), plus some older ones
    Frontier,
}

impl DidLayout {
    fn did_id(self, rng: &mut StdRng, i: usize, n: usize, max: u64) -> u64 {
        match self {
            Self::Uniform => rng.random_range(1..=max),
            Self::Frontier => {
                let frontier = 1 + (i as u64 * max) / n as u64;
                if rng.random_bool(0.7) {
                    frontier.saturating_sub(rng.random_range(0..100_000)).max(1)
                } else {
                    rng.random_range(1..=frontier)
                }
            }
        }
    }
}

/// a TID-shaped rkey: 13 chars of sortable base32
fn tid(micros: u64, clock: u64) -> String {
    const S32: &[u8; 32] = b"234567abcdefghijklmnopqrstuvwxyz";
    let v = (micros << 10) | (clock & 0x3ff);
    (0..13)
        .rev()
        .map(|i| S32[((v >> (i * 5)) & 31) as usize] as char)
        .collect()
}

fn generate(cfg: &Config, layout: DidLayout, rng: &mut StdRng) -> Vec<Entry> {
    let start_micros = 1_680_000_000_000_000; // ~2023
    (0..cfg.entries)
        .map(|i| {
            if rng.random_range(0..100) < cfg.deleted_pct {
                return (DidId(0), RKey(String::new()));
            }
            let did = layout.did_id(rng, i, cfg.entries, cfg.max_did_id);
            let micros = start_micros + i as u64 * 4_000_000 + rng.random_range(0..1_000_000);
            (DidId(did), RKey(tid(micros, rng.random_range(0..1024))))
        })
        .collect()
}

fn legacy(entries: Vec<Entry>) -> Vec<u8> {
    _bincode_opts().serialize(&TargetLinkers(entries)).unwrap()
}

/// a remove-only patch operand, encoded by hand: the encoder is private to the
/// merge op. `remove_operand_format_is_accepted` checks it against `full_merge`.
fn remove_operand(entry: &Entry) -> Vec<u8> {
    let mut out = vec![255, 1];
    _bincode_opts()
        .serialize_into(&mut out, &(vec![entry], Vec::<Entry>::new()))
        .unwrap();
    out
}

/// one bincode varint (big-endian, per `_bincode_opts`)
fn varint(bytes: &mut &[u8]) -> u64 {
    let (v, rest) = match *bytes {
        [b @ 0..=250, rest @ ..] => (*b as u64, rest),
        [251, a, b, rest @ ..] => (u16::from_be_bytes([*a, *b]) as u64, rest),
        [252, a, b, c, d, rest @ ..] => (u32::from_be_bytes([*a, *b, *c, *d]) as u64, rest),
        [253, rest @ ..] if rest.len() >= 8 => {
            let (n, rest) = rest.split_at(8);
            (u64::from_be_bytes(n.try_into().unwrap()), rest)
        }
        _ => panic!("bad varint at {:?}", &bytes[..bytes.len().min(9)]),
    };
    *bytes = rest;
    v
}

/// walk an encoded `TargetLinkers` without decoding it: (did id, rkey bytes)
struct Entries<'a> {
    rest: &'a [u8],
    remaining: u64,
}

impl<'a> Entries<'a> {
    fn new(mut bytes: &'a [u8]) -> Self {
        let remaining = varint(&mut bytes);
        Self {
            rest: bytes,
            remaining,
        }
    }
}

impl<'a> Iterator for Entries<'a> {
    type Item = (u64, &'a [u8]);
    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            assert!(self.rest.is_empty(), "trailing bytes after last entry");
            return None;
        }
        self.remaining -= 1;
        let did = varint(&mut self.rest);
        let len = usize::try_from(varint(&mut self.rest)).expect("rkey length fits usize");
        let (rkey, rest) = self.rest.split_at(len);
        self.rest = rest;
        Some((did, rkey))
    }
}

fn walk_alive(bytes: &[u8]) -> u64 {
    Entries::new(bytes).filter(|&(did, _)| did != 0).count() as u64
}

/// (alive, distinct dids)
fn walk_roaring(bytes: &[u8]) -> (u64, u64) {
    let mut alive = 0;
    let mut seen = RoaringTreemap::new();
    for (did, _) in Entries::new(bytes) {
        if did != 0 {
            alive += 1;
            seen.insert(did);
        }
    }
    (alive, seen.len())
}

/// (alive, distinct dids), with u32 ids only: not an option past 2^32 dids
fn walk_roaring32(bytes: &[u8]) -> (u64, u64) {
    let mut alive = 0;
    let mut seen = RoaringBitmap::new();
    for (did, _) in Entries::new(bytes) {
        if did != 0 {
            alive += 1;
            seen.insert(u32::try_from(did).expect("did id fits u32"));
        }
    }
    (alive, seen.len())
}

/// (alive, distinct dids). in the service `max_did_id` would come from the id
/// sequence; every id in the list is at most that.
fn walk_bitset(bytes: &[u8], max_did_id: u64) -> (u64, u64) {
    let bits = usize::try_from(max_did_id + 1).expect("did id space fits usize");
    let mut alive = 0;
    let mut seen = FixedBitSet::with_capacity(bits);
    for (did, _) in Entries::new(bytes) {
        if did != 0 {
            alive += 1;
            seen.insert(usize::try_from(did).expect("did id fits usize"));
        }
    }
    (alive, seen.count_ones(..) as u64)
}

/// (alive, distinct dids), small-list style
fn walk_hashset(bytes: &[u8]) -> (u64, u64) {
    let mut alive = 0;
    let mut seen = HashSet::new();
    for (did, _) in Entries::new(bytes) {
        if did != 0 {
            alive += 1;
            seen.insert(did);
        }
    }
    (alive, seen.len() as u64)
}

/// the service's count path (bincode-driven walk, strategy picked by size)
fn service_count_and_distinct(bytes: &[u8], max_did_id: u64) -> (u64, u64) {
    let (counts, distinct) =
        rocks_linkers_walk::count_and_distinct(bytes, DidId(max_did_id)).unwrap();
    (counts.alive, distinct)
}

/// what `TargetLinkers::count_distinct_dids` does (it's private)
fn hashset_distinct(linkers: &TargetLinkers) -> u64 {
    linkers
        .0
        .iter()
        .filter_map(|(DidId(id), _)| if *id == 0 { None } else { Some(id) })
        .collect::<HashSet<_>>()
        .len() as u64
}

/// fastest of `reps` runs, and the last result
fn time<T>(reps: usize, mut f: impl FnMut() -> T) -> (Duration, T) {
    let mut best = Duration::MAX;
    let mut out = None;
    for _ in 0..reps {
        let t0 = Instant::now();
        let r = black_box(f());
        best = best.min(t0.elapsed());
        out = Some(r);
    }
    (best, out.expect("at least one rep"))
}

fn report(label: &str, d: Duration) {
    println!("  {label:<44} {:>8.3}s", d.as_secs_f64());
}

/// the current read path, phase by phase: (alive, distinct)
fn current_path(bytes: &[u8], reps: usize) -> (u64, u64) {
    let mut best = [Duration::MAX; 4];
    let mut counts = (0, 0);
    for _ in 0..reps {
        let t0 = Instant::now();
        let linkers: TargetLinkers = _bincode_opts().deserialize(bytes).unwrap();
        let t1 = Instant::now();
        let (alive, _) = black_box(linkers.count());
        let t2 = Instant::now();
        let distinct = black_box(hashset_distinct(&linkers));
        let t3 = Instant::now();
        drop(linkers);
        let t4 = Instant::now();
        for (b, d) in best.iter_mut().zip([t1 - t0, t2 - t1, t3 - t2, t4 - t3]) {
            *b = (*b).min(d);
        }
        counts = (alive, distinct);
    }
    report("current: decode", best[0]);
    report("current: count()", best[1]);
    report("current: HashSet distinct", best[2]);
    report("current: drop", best[3]);
    report("current: total", best.iter().sum());
    counts
}

#[test]
fn remove_operand_format_is_accepted() {
    let a = (DidId(1), RKey("a".into()));
    let b = (DidId(2), RKey("b".into()));
    let base = legacy(vec![a.clone(), b.clone()]);
    let op = remove_operand(&a);
    let (merged, failures) = full_merge(Some(base.as_slice()), [op.as_slice()]);
    assert!(failures.is_empty(), "{failures:?}");
    assert_eq!(merged, legacy(vec![(DidId(0), RKey(String::new())), b]));
}

#[test]
#[ignore = "benchmark: slow, and wants --release"]
fn huge_list_read_paths() {
    let cfg = Config::from_env();
    let mut rng = StdRng::seed_from_u64(0x00c0_ffee);

    for layout in [DidLayout::Uniform, DidLayout::Frontier] {
        let entries = generate(&cfg, layout, &mut rng);
        // removal targets for the merge, picked before the entries are consumed
        let to_remove: Vec<Entry> = (0..cfg.merge_ops)
            .map(|_| entries[rng.random_range(0..entries.len())].clone())
            .filter(|(DidId(id), _)| *id != 0)
            .collect();
        let bytes = legacy(entries);

        println!(
            "\n{layout:?}: {} entries, {:.1} MB, ~{}% deleted, did ids 1..={}",
            cfg.entries,
            bytes.len() as f64 / 1e6,
            cfg.deleted_pct,
            cfg.max_did_id,
        );

        let expected = current_path(&bytes, cfg.reps);

        let (d, alive) = time(cfg.reps, || walk_alive(&bytes));
        report("walk: alive count", d);
        assert_eq!(alive, expected.0);

        let (d, counts) = time(cfg.reps, || walk_roaring(&bytes));
        report("walk: alive + RoaringTreemap distinct", d);
        assert_eq!(counts, expected);

        let (d, counts) = time(cfg.reps, || walk_roaring32(&bytes));
        report("walk: alive + RoaringBitmap (u32) distinct", d);
        assert_eq!(counts, expected);

        let (d, counts) = time(cfg.reps, || walk_bitset(&bytes, cfg.max_did_id));
        report("walk: alive + FixedBitSet distinct", d);
        assert_eq!(counts, expected);

        let (d, counts) = time(cfg.reps, || {
            service_count_and_distinct(&bytes, cfg.max_did_id)
        });
        report("service: count_and_distinct", d);
        assert_eq!(counts, expected);

        let (d, copied) = time(cfg.reps, || bytes.to_vec());
        report("merge floor: copy the base", d);
        drop(copied);

        let one_add_entry = (DidId(cfg.max_did_id), RKey(tid(0, 0)));
        let one_add = legacy(vec![one_add_entry.clone()]);
        let (d, expected) = time(cfg.reps, || {
            decode_apply_encode(
                &bytes,
                &HashSet::new(),
                std::slice::from_ref(&one_add_entry),
            )
        });
        report("old merge path: 1 add", d);
        let (d, (merged, failures)) = time(cfg.reps, || {
            full_merge(Some(bytes.as_slice()), [one_add.as_slice()])
        });
        report("full_merge: 1 legacy add", d);
        assert!(failures.is_empty(), "{failures:?}");
        assert!(
            merged == expected,
            "1-add merge differs from decode/apply/encode"
        );
        drop((merged, expected));

        // mostly single adds, with a remove every ~6th op
        let mut removes = to_remove.iter();
        let mut removed = HashSet::new();
        let mut added = vec![];
        let ops: Vec<Vec<u8>> = (0..cfg.merge_ops)
            .filter_map(|i| {
                if i % 6 == 5 {
                    let entry = removes.next()?;
                    removed.insert(entry.clone());
                    Some(remove_operand(entry))
                } else {
                    let did = rng.random_range(1..=cfg.max_did_id);
                    let entry = (DidId(did), RKey(tid(i as u64, 0)));
                    added.push(entry.clone());
                    Some(legacy(vec![entry]))
                }
            })
            .collect();
        let label = format!("{} ops ({} adds)", ops.len(), added.len());
        let (d, expected) = time(cfg.reps, || decode_apply_encode(&bytes, &removed, &added));
        report(&format!("old merge path: {label}"), d);
        let (d, (merged, failures)) = time(cfg.reps, || {
            full_merge(Some(bytes.as_slice()), ops.iter().map(Vec::as_slice))
        });
        report(&format!("full_merge: {label}"), d);
        assert!(failures.is_empty(), "{failures:?}");
        assert!(
            merged == expected,
            "{label} merge differs from decode/apply/encode"
        );
    }
}

/// the old full merge's work, done independently of the merge op: decode the
/// base, zero removed entries, append, re-encode. the removes here only ever
/// match base entries (adds get distinct rkeys), so their order against the
/// adds doesn't matter.
fn decode_apply_encode(bytes: &[u8], removes: &HashSet<Entry>, adds: &[Entry]) -> Vec<u8> {
    let TargetLinkers(mut linkers) = _bincode_opts().deserialize(bytes).unwrap();
    if !removes.is_empty() {
        for entry in linkers.iter_mut() {
            if removes.contains(entry) {
                *entry = (DidId(0), RKey(String::new()));
            }
        }
    }
    linkers.extend_from_slice(adds);
    _bincode_opts().serialize(&TargetLinkers(linkers)).unwrap()
}

/// where a bitset over the whole did id space starts beating a HashSet
#[test]
#[ignore = "benchmark: wants --release"]
fn small_list_distinct_crossover() {
    let cfg = Config::from_env();
    let mut rng = StdRng::seed_from_u64(0x00c0_ffee);
    println!("\ndistinct dids, per list (did ids 1..={})", cfg.max_did_id);
    println!(
        "  {:>10} {:>12} {:>12}",
        "entries", "HashSet", "FixedBitSet"
    );
    for n in [100, 1_000, 10_000, 30_000, 100_000, 300_000, 1_000_000] {
        let small = Config {
            entries: n,
            ..Config::from_env()
        };
        let bytes = legacy(generate(&small, DidLayout::Uniform, &mut rng));
        let reps = (10_000_000 / n).clamp(5, 10_000);
        let (hash, expected) = time(reps, || walk_hashset(&bytes));
        let (bits, counts) = time(reps, || walk_bitset(&bytes, cfg.max_did_id));
        assert_eq!(counts, expected);
        println!(
            "  {n:>10} {:>10.1}µs {:>10.1}µs",
            hash.as_secs_f64() * 1e6,
            bits.as_secs_f64() * 1e6,
        );
    }
}
