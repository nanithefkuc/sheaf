//! Behavior of the shared contract types that other modules and the on-disk
//! format rely on (design §3.1, §3.7).

use proptest::prelude::*;
use sheaf_core::dirop::RelPath;
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ParentsDelta, SheetFlags};

#[test]
fn rel_path_rejects_every_non_normalized_form() {
    for (bad, reason) in [
        ("", "empty"),
        ("/etc/passwd", "absolute"),
        ("a\0b", "contains NUL"),
        ("a//b", "empty, `.`, or `..` component"),
        ("a/", "empty, `.`, or `..` component"),
        ("./a", "empty, `.`, or `..` component"),
        ("a/../b", "empty, `.`, or `..` component"),
    ] {
        let err = RelPath::new(bad).expect_err(bad);
        assert_eq!(err.reason, reason, "{bad:?}");
        assert_eq!(err.path, bad);
        assert!(err.to_string().contains(reason));
    }
    let ok = RelPath::new("src/lib.rs").expect("normalized path");
    assert_eq!(ok.as_str(), "src/lib.rs");
    assert_eq!(ok.to_string(), "src/lib.rs");
    assert_eq!(String::from(ok.clone()), "src/lib.rs");
    assert_eq!(RelPath::try_from("src/lib.rs".to_owned()), Ok(ok));
}

#[test]
fn rel_path_prefix_filter_strips_trailing_slash_and_leading_dot_slash() {
    assert_eq!(RelPath::from_prefix_filter("src/").unwrap().as_str(), "src");
    assert_eq!(
        RelPath::from_prefix_filter("crates/foo/src///")
            .unwrap()
            .as_str(),
        "crates/foo/src"
    );
    assert_eq!(
        RelPath::from_prefix_filter("././src/lib/").unwrap().as_str(),
        "src/lib"
    );
    assert_eq!(
        RelPath::from_prefix_filter("src/lib.rs").unwrap().as_str(),
        "src/lib.rs"
    );
    for (bad, reason) in [
        ("/", "absolute"),
        ("/src/", "absolute"),
        ("", "empty"),
        ("./", "empty"),
        ("a//b/", "empty, `.`, or `..` component"),
        ("../src/", "empty, `.`, or `..` component"),
        ("src/./", "empty, `.`, or `..` component"),
        ("src/../", "empty, `.`, or `..` component"),
        ("a\0b/", "contains NUL"),
    ] {
        let err = RelPath::from_prefix_filter(bad).expect_err(bad);
        assert_eq!(err.reason, reason, "{bad:?}");
    }
}

#[test]
fn rel_path_prefix_is_component_wise() {
    let dir = RelPath::new("a/b").unwrap();
    assert!(RelPath::new("a/b").unwrap().starts_with(&dir));
    assert!(RelPath::new("a/b/c").unwrap().starts_with(&dir));
    assert!(
        !RelPath::new("a/bc").unwrap().starts_with(&dir),
        "sibling sharing a byte prefix"
    );
    assert!(!RelPath::new("a").unwrap().starts_with(&dir));
}

#[test]
fn rel_path_deserialization_validates() {
    // A corrupt or hostile WAL must not smuggle an escaping path into the
    // executor (§3.9): decoding re-validates.
    let good = postcard::to_allocvec(&RelPath::new("x/y").unwrap()).unwrap();
    assert_eq!(
        postcard::from_bytes::<RelPath>(&good).unwrap().as_str(),
        "x/y"
    );
    let bad = postcard::to_allocvec(&"../escape".to_owned()).unwrap();
    assert!(postcard::from_bytes::<RelPath>(&bad).is_err());
}

#[test]
fn sheet_flags_combine_and_test() {
    let both = SheetFlags::CONFLICT.union(SheetFlags::STALE_WRITE);
    assert!(both.contains(SheetFlags::CONFLICT));
    assert!(both.contains(SheetFlags::STALE_WRITE));
    assert!(!SheetFlags::CONFLICT.contains(SheetFlags::STALE_WRITE));
    assert!(SheetFlags::NONE.contains(SheetFlags::NONE));
    assert_eq!(SheetFlags::default(), SheetFlags::NONE);
}

fn mask_of(ids: &[u64]) -> Mask {
    ids.iter().copied().collect()
}

#[test]
fn mask_set_operations() {
    let a = mask_of(&[1, 2, 3]);
    let b = mask_of(&[3, 4]);
    assert_eq!(a.union(&b), mask_of(&[1, 2, 3, 4]));
    assert_eq!(a.intersection(&b), mask_of(&[3]));
    assert_eq!(a.difference(&b), mask_of(&[1, 2]));
    assert_eq!(a.symmetric_difference(&b), mask_of(&[1, 2, 4]));
    assert!(mask_of(&[1, 2]).is_subset(&a));
    assert!(!b.is_subset(&a));
    assert!(mask_of(&[9]).is_disjoint(&a));
    assert_eq!((a.min(), a.max(), a.len()), (Some(1), Some(3), 3));
    assert!(Mask::new().is_empty() && Mask::new().min().is_none());

    let mut m = Mask::new();
    assert!(m.insert(5));
    assert!(!m.insert(5));
    m.extend([6, 7]);
    assert!(m.remove(6));
    assert!(!m.remove(6));
    assert!(m.contains(7) && !m.contains(6));
    assert_eq!(m.iter().rev().collect::<Vec<_>>(), vec![7, 5]);
}

proptest! {
    #[test]
    fn fingerprint_identifies_sets(xs in prop::collection::vec(0u64..64, 0..16),
                                   ys in prop::collection::vec(0u64..64, 0..16)) {
        let a: Mask = xs.iter().copied().collect();
        let reversed: Mask = xs.iter().rev().copied().collect();
        prop_assert_eq!(a.fingerprint(), reversed.fingerprint());
        let b: Mask = ys.iter().copied().collect();
        prop_assert_eq!(a == b, a.fingerprint() == b.fingerprint());
    }

    #[test]
    fn parents_delta_round_trips(base in prop::collection::btree_set(0u64..64, 0..16),
                                 next in prop::collection::btree_set(0u64..64, 0..16)) {
        let base: Mask = base.into_iter().collect();
        let next: Mask = next.into_iter().collect();
        let delta = ParentsDelta::between(&base, &next);
        prop_assert_eq!(delta.apply(&base), next.clone());
        // The delta is minimal: it only names ids that actually change.
        prop_assert!(delta.add.iter().all(|id| !base.contains(*id) && next.contains(*id)));
        prop_assert!(delta.remove.iter().all(|id| base.contains(*id) && !next.contains(*id)));
    }
}

#[test]
fn sequential_parents_encode_as_one_add() {
    // §3.1: a sequential edit is `add = [prev]` against `prev.parents ∪ {prev}`.
    let prev_parents = mask_of(&[1, 2]);
    let mut base = prev_parents.clone();
    base.insert(3);
    let next = mask_of(&[1, 2, 3]);
    let delta = ParentsDelta::between(&base, &next);
    assert!(delta.add.is_empty() && delta.remove.is_empty());
    let delta = ParentsDelta::between(&prev_parents, &next);
    assert_eq!(
        delta,
        ParentsDelta {
            add: vec![3],
            remove: vec![]
        }
    );
}
