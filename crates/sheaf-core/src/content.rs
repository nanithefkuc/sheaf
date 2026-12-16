//! Effective content resolution for a mask: kind, bytes, mode (design §3.1).
//!
//! * *Kind* is set by the highest-SheetId kind-defining Sheet in the mask:
//!   `Whole` sets its own [`ContentKind`], `TextOps` implies `Text`, `Meta`
//!   defines none.
//! * *`TextLww` / `Binary` / `Symlink`* bytes are that `Whole` Sheet's blob.
//!   Resolution is O(1) and never touches the Fugue tree.
//! * *`Text`* bytes are the Fugue projection of the mask (§3.4–§3.5).
//! * *Mode* is the highest-SheetId `Meta` in the mask, if any; otherwise the
//!   DAG's [`FileDag::base_mode`] (the mode inherited from a re-genesis
//!   base, §3.8.3); otherwise `None` ("mode at creation").

use crate::blob::{BlobError, BlobSource};
use crate::dag::FileDag;
use crate::ids::SheetId;
use crate::mask::Mask;
use crate::sheet::{ContentKind, SheetPayload};
use crate::tree::FugueTree;

/// Materialized effective content of one file under one mask.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Resolved {
    pub kind: ContentKind,
    pub bytes: Vec<u8>,
    /// Highest-`Meta` mode in the mask, else the DAG's re-genesis base mode;
    /// `None` means "mode at creation", which the store supplies.
    pub mode: Option<u32>,
}

#[derive(Debug, thiserror::Error)]
pub enum ResolveError {
    #[error("sheet {0} is not in the DAG")]
    SheetNotInDag(SheetId),
    #[error("mask contains no kind-defining Sheet")]
    NoKindDefiningSheet,
    #[error("the tree does not replay every Sheet in the mask")]
    TreeDoesNotCoverMask,
    #[error(transparent)]
    Blob(#[from] BlobError),
}

/// Resolve the effective content of `mask` (§3.1).
///
/// The tree must have been built over (or extended to cover) a causally
/// closed set containing `mask` whenever the effective kind is `Text`;
/// [`ResolveError::TreeDoesNotCoverMask`] reports a violation.
pub fn resolve(
    dag: &FileDag,
    tree: &FugueTree,
    mask: &Mask,
    blobs: &dyn BlobSource,
) -> Result<Resolved, ResolveError> {
    let mut last_kind: Option<(SheetId, ContentKind)> = None;
    let mut mode: Option<(SheetId, u32)> = None;
    for id in mask.iter() {
        let sheet = dag.get(id).ok_or(ResolveError::SheetNotInDag(id))?;
        match &sheet.payload {
            SheetPayload::TextOps(_) => last_kind = Some((id, ContentKind::Text)),
            SheetPayload::Whole { kind, .. } => last_kind = Some((id, *kind)),
            SheetPayload::Meta { mode: new_mode } => mode = Some((id, *new_mode)),
        }
    }

    let Some((kind_sheet, kind)) = last_kind else {
        return Err(ResolveError::NoKindDefiningSheet);
    };
    let bytes = match kind {
        ContentKind::Text => {
            if !mask.is_subset(tree.replayed()) {
                return Err(ResolveError::TreeDoesNotCoverMask);
            }
            tree.project(mask)
        }
        ContentKind::TextLww | ContentKind::Binary | ContentKind::Symlink => {
            let sheet = dag
                .get(kind_sheet)
                .expect("kind-defining id came from this DAG");
            let blob = match &sheet.payload {
                SheetPayload::Whole { blob, .. } => blob,
                _ => unreachable!("only Whole sheets define non-text kinds"),
            };
            blobs.blob(blob)?.into_owned()
        }
    };

    Ok(Resolved {
        kind,
        bytes,
        mode: mode.map(|(_, mode)| mode).or(dag.base_mode()),
    })
}

/// Fast-path content resolution that avoids building or touching a
/// [`FugueTree`] whenever possible:
///
/// * Non-`Text` kinds (`TextLww`, `Binary`, `Symlink`) read the winning `Whole`
///   blob directly.
/// * A `Text` mask containing exactly one content-bearing Sheet whose payload
///   is `Whole` resolves identically to that blob's bytes without CRDT replay.
///
/// Returns `Ok(None)` when the mask requires a [`FugueTree`] projection
/// (any `TextOps` Sheet or multiple text Sheets).
pub fn resolve_without_tree(
    dag: &FileDag,
    mask: &Mask,
    blobs: &dyn BlobSource,
) -> Result<Option<Resolved>, ResolveError> {
    let mut last_kind: Option<(SheetId, ContentKind)> = None;
    let mut mode: Option<(SheetId, u32)> = None;
    let mut text_content_sheets: usize = 0;
    for id in mask.iter() {
        let sheet = dag.get(id).ok_or(ResolveError::SheetNotInDag(id))?;
        match &sheet.payload {
            SheetPayload::TextOps(_) => {
                last_kind = Some((id, ContentKind::Text));
                text_content_sheets += 1;
            }
            SheetPayload::Whole { kind, .. } => {
                last_kind = Some((id, *kind));
                if *kind == ContentKind::Text {
                    text_content_sheets += 1;
                }
            }
            SheetPayload::Meta { mode: new_mode } => mode = Some((id, *new_mode)),
        }
    }

    let Some((kind_sheet, kind)) = last_kind else {
        return Err(ResolveError::NoKindDefiningSheet);
    };
    let resolved_mode = mode.map(|(_, m)| m).or(dag.base_mode());

    match kind {
        ContentKind::TextLww | ContentKind::Binary | ContentKind::Symlink => {
            let sheet = dag
                .get(kind_sheet)
                .expect("kind-defining id came from this DAG");
            let blob = match &sheet.payload {
                SheetPayload::Whole { blob, .. } => blob,
                _ => unreachable!("only Whole sheets define non-text kinds"),
            };
            Ok(Some(Resolved {
                kind,
                bytes: blobs.blob(blob)?.into_owned(),
                mode: resolved_mode,
            }))
        }
        ContentKind::Text if text_content_sheets == 1 => {
            let sheet = dag
                .get(kind_sheet)
                .expect("kind-defining id came from this DAG");
            match &sheet.payload {
                SheetPayload::Whole { blob, .. } => Ok(Some(Resolved {
                    kind,
                    bytes: blobs.blob(blob)?.into_owned(),
                    mode: resolved_mode,
                })),
                _ => Ok(None),
            }
        }
        ContentKind::Text => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blob::{MemBlobs, hash_bytes};
    use crate::ids::ActorId;
    use crate::sheet::{PosOp, Sheet, SheetFlags};

    const FILE: u64 = 11;

    fn sheet(id: SheetId, parents: &[SheetId], payload: SheetPayload) -> Sheet {
        Sheet {
            id,
            file_id: FILE,
            parents: parents.iter().copied().collect(),
            actor: 1 as ActorId,
            op_group: None,
            flags: SheetFlags::NONE,
            stale_base: None,
            timestamp_ns: 0,
            payload,
        }
    }

    struct Fixture {
        dag: FileDag,
        blobs: MemBlobs,
    }

    impl Fixture {
        fn new() -> Self {
            Fixture {
                dag: FileDag::new(FILE),
                blobs: MemBlobs::default(),
            }
        }

        fn ops(&mut self, id: SheetId, parents: &[SheetId], ops: Vec<PosOp>) -> SheetId {
            self.dag
                .insert(sheet(id, parents, SheetPayload::TextOps(ops)))
                .unwrap();
            id
        }

        fn whole(
            &mut self,
            id: SheetId,
            parents: &[SheetId],
            content: &[u8],
            kind: ContentKind,
        ) -> SheetId {
            let blob = self.blobs.put(content);
            self.dag
                .insert(sheet(
                    id,
                    parents,
                    SheetPayload::Whole {
                        blob,
                        size: content.len() as u64,
                        kind,
                    },
                ))
                .unwrap();
            id
        }

        fn meta(&mut self, id: SheetId, parents: &[SheetId], mode: u32) -> SheetId {
            self.dag
                .insert(sheet(id, parents, SheetPayload::Meta { mode }))
                .unwrap();
            id
        }

        fn tree(&self, ids: &[SheetId]) -> FugueTree {
            let replay: Mask = ids.iter().copied().collect();
            FugueTree::build(&self.dag, &replay, &self.blobs).unwrap()
        }

        fn resolve(&self, tree: &FugueTree, ids: &[SheetId]) -> Result<Resolved, ResolveError> {
            let mask: Mask = ids.iter().copied().collect();
            resolve(&self.dag, tree, &mask, &self.blobs)
        }
    }

    fn insert(pos: usize, bytes: &[u8]) -> PosOp {
        PosOp::Insert {
            byte_pos: pos,
            bytes: bytes.to_vec(),
        }
    }

    #[test]
    fn text_ops_resolve_through_the_tree() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"AB", ContentKind::Text);
        fx.ops(2, &[1], vec![insert(1, b"X")]);
        let tree = fx.tree(&[1, 2]);
        let resolved = fx.resolve(&tree, &[1, 2]).unwrap();
        assert_eq!(resolved.kind, ContentKind::Text);
        assert_eq!(resolved.bytes, b"AXB");
        assert_eq!(resolved.mode, None);
        assert_eq!(fx.resolve(&tree, &[1]).unwrap().bytes, b"AB");
    }

    #[test]
    fn lww_kinds_take_the_highest_sheet_blob() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"locked-1", ContentKind::TextLww);
        fx.whole(2, &[1], b"locked-2", ContentKind::TextLww);
        let tree = fx.tree(&[1, 2]);
        assert_eq!(fx.resolve(&tree, &[1, 2]).unwrap().bytes, b"locked-2");
        assert_eq!(fx.resolve(&tree, &[1]).unwrap().bytes, b"locked-1");

        fx.whole(3, &[1, 2], &[0, 0xff, 7], ContentKind::Binary);
        let tree = fx.tree(&[1, 2, 3]);
        let resolved = fx.resolve(&tree, &[1, 2, 3]).unwrap();
        assert_eq!(resolved.kind, ContentKind::Binary);
        assert_eq!(resolved.bytes, vec![0, 0xff, 7]);

        fx.whole(4, &[1, 2, 3], b"target", ContentKind::Symlink);
        let tree = fx.tree(&[1, 2, 3, 4]);
        let resolved = fx.resolve(&tree, &[1, 2, 3, 4]).unwrap();
        assert_eq!(resolved.kind, ContentKind::Symlink);
        assert_eq!(resolved.bytes, b"target");
    }

    #[test]
    fn mode_is_the_highest_meta() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"x", ContentKind::Text);
        fx.meta(2, &[1], 0o644);
        fx.meta(3, &[1, 2], 0o755);
        let tree = fx.tree(&[1, 2, 3]);
        assert_eq!(fx.resolve(&tree, &[1]).unwrap().mode, None);
        assert_eq!(fx.resolve(&tree, &[1, 2]).unwrap().mode, Some(0o644));
        assert_eq!(fx.resolve(&tree, &[1, 3]).unwrap().mode, Some(0o755));
    }

    #[test]
    fn base_mode_is_the_mode_fallback() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"x", ContentKind::Text);
        let tree = fx.tree(&[1]);
        assert_eq!(fx.resolve(&tree, &[1]).unwrap().mode, None);
        fx.dag.set_base_mode(Some(0o700));
        assert_eq!(fx.resolve(&tree, &[1]).unwrap().mode, Some(0o700));

        // A `Meta` in the mask still wins over the inherited base mode.
        fx.meta(2, &[1], 0o755);
        let tree = fx.tree(&[1, 2]);
        assert_eq!(fx.resolve(&tree, &[1, 2]).unwrap().mode, Some(0o755));
        assert_eq!(fx.resolve(&tree, &[1]).unwrap().mode, Some(0o700));
    }

    #[test]
    fn kind_switches_use_the_highest_kind_defining_sheet() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"hello", ContentKind::Text);
        fx.whole(2, &[1], &[1, 2, 3], ContentKind::Binary);
        // Switch back to text: §3.2 emits one Whole{Text} to seed the tree.
        fx.whole(4, &[1, 2], b"hello again", ContentKind::Text);
        fx.ops(5, &[1, 2, 4], vec![insert(11, b"!")]);
        let all = [1, 2, 4, 5];
        let tree = fx.tree(&all);

        let binary = fx.resolve(&tree, &[1, 2]).unwrap();
        assert_eq!(binary.kind, ContentKind::Binary);
        assert_eq!(binary.bytes, vec![1, 2, 3]);

        let text = fx.resolve(&tree, &all).unwrap();
        assert_eq!(text.kind, ContentKind::Text);
        assert_eq!(text.bytes, b"hello again!");

        // The pre-binary text still belongs to the tree but is hidden by the
        // reset's deletes, so it resurrects when the reset is undone.
        let old = fx.resolve(&tree, &[1]).unwrap();
        assert_eq!(old.bytes, b"hello");
    }

    #[test]
    fn empty_and_meta_only_masks_have_no_kind() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"x", ContentKind::Text);
        fx.meta(2, &[1], 0o600);
        let tree = fx.tree(&[1, 2]);
        assert!(matches!(
            fx.resolve(&tree, &[]),
            Err(ResolveError::NoKindDefiningSheet)
        ));
        assert!(matches!(
            fx.resolve(&tree, &[2]),
            Err(ResolveError::NoKindDefiningSheet)
        ));
    }

    #[test]
    fn unknown_mask_ids_are_rejected() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"x", ContentKind::Text);
        let tree = fx.tree(&[1]);
        assert!(matches!(
            fx.resolve(&tree, &[1, 9]),
            Err(ResolveError::SheetNotInDag(9))
        ));
    }

    #[test]
    fn missing_blobs_are_reported() {
        let mut fx = Fixture::new();
        let blob = hash_bytes(b"gone");
        fx.dag
            .insert(sheet(
                1,
                &[],
                SheetPayload::Whole {
                    blob,
                    size: 4,
                    kind: ContentKind::Binary,
                },
            ))
            .unwrap();
        let empty = FugueTree::new(FILE);
        assert!(matches!(
            fx.resolve(&empty, &[1]),
            Err(ResolveError::Blob(BlobError::Missing(found))) if found == blob
        ));
    }

    #[test]
    fn text_resolution_requires_tree_coverage() {
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"a", ContentKind::Text);
        fx.ops(2, &[1], vec![insert(1, b"b")]);
        let tree = fx.tree(&[1]);
        assert!(matches!(
            fx.resolve(&tree, &[1, 2]),
            Err(ResolveError::TreeDoesNotCoverMask)
        ));
        // Non-text kinds do not need the tree at all.
        fx.whole(3, &[1, 2], b"lww", ContentKind::TextLww);
        let empty = FugueTree::new(FILE);
        assert_eq!(fx.resolve(&empty, &[3]).unwrap().bytes, b"lww");
    }

    #[test]
    fn whole_text_seed_replays_deletes_and_insert() {
        // A tree error inside Whole replayed through build must surface as an
        // error, not a panic (here: the blob is present, so this is a normal
        // successful case and the run anchors are ROOT/END).
        let mut fx = Fixture::new();
        fx.whole(1, &[], b"AB", ContentKind::Text);
        fx.whole(2, &[1], b"CD", ContentKind::Text);
        let tree = fx.tree(&[1, 2]);
        assert_eq!(tree.run_count(), 2);
        assert_eq!(tree.run(crate::tree::RunId(1)).unwrap().left, None);
        assert_eq!(tree.run(crate::tree::RunId(1)).unwrap().right, None);
        assert_eq!(fx.resolve(&tree, &[1, 2]).unwrap().bytes, b"CD");
        assert!(
            FugueTree::build(&fx.dag, &[1, 2].into_iter().collect::<Mask>(), &fx.blobs).is_ok()
        );
    }
}
