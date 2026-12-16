//! Shared proptest history generators (§10.1 #1, #7, #8, #10).
//!
//! Generation is split in two so that shrinking works:
//!
//! 1. [`Action`] is the abstract history: a small, shrinkable list of edit,
//!    undo/redo, stale-write, view, and whole-content actions. Positions are
//!    hints, not positions: a hint is clamped and snapped to a UTF-8 char
//!    boundary of the *current* projection when the action is interpreted.
//! 2. [`interpret`] deterministically turns a `&[Action]` into a [`History`].
//!
//! Because interpretation is deterministic and every position is clamped,
//! proptest can shrink the action vector and re-interpret it: the resulting
//! history always consists of valid Sheets whose ops apply to their `parents`'
//! projection. (The `generated_histories_are_valid` test checks exactly that.)
//!
//! Ids are WAL Lsns: every action consumes one, and a Sheet created by that
//! action takes the Lsn as its `SheetId`. Ids are therefore strictly
//! increasing starting at 1. `live_masks` records the initial empty mask at
//! Lsn 0 and, after every action that changes (or creates) a View's mask, the
//! new `(lsn, view, mask)` — the input to the exact-state shortcut (§3.6).
//!
//! Views: view 0 starts empty. [`Action::SpawnView`] clones a view's live mask
//! into a fresh view id while `HistoryConfig::views` allows it; edit actions
//! pick a view by hint. Undo/redo is a mask toggle of a Sheet already seen by
//! that view. A stale write diffs against an older live mask of the view,
//! records `parents = <that older mask>` and `STALE_WRITE`/`stale_base`, and
//! then merges the Sheet into the view's current mask (the no-hazard path of
//! §4.6 step 3: `project(current ∪ {S_new})`).

use std::collections::BTreeMap;

use proptest::prelude::*;
use sheaf_core::blob::MemBlobs;
use sheaf_core::ids::{ActorId, FileId, Lsn, SheetId, ViewId};
use sheaf_core::mask::Mask;
use sheaf_core::sheet::{ContentKind, PosOp, Sheet, SheetFlags, SheetPayload};

use crate::OracleError;
use crate::fugue::ReferenceDoc;

/// File id used by every generated [`History`].
pub const DEFAULT_FILE: FileId = 1;

/// Shape limits for [`interpret`] and [`arb_history`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HistoryConfig {
    /// Maximum number of actions interpreted (and generated).
    pub max_actions: usize,
    /// Maximum number of Views (at least 1 effectively; 0 is treated as 1).
    pub views: usize,
    /// Maximum bytes of one textual insert, truncated on a char boundary.
    pub max_text_bytes: usize,
    /// Maximum bytes of one textual delete.
    pub max_delete_bytes: usize,
}

impl Default for HistoryConfig {
    fn default() -> Self {
        HistoryConfig {
            max_actions: 48,
            views: 2,
            max_text_bytes: 24,
            max_delete_bytes: 16,
        }
    }
}

/// One abstract history step. Interpretation is deterministic; every position
/// is a hint clamped against the projection it is applied to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Insert `text` at the char boundary at or before byte `pos`.
    Insert { view: u16, pos: u32, text: String },
    /// Delete up to `len` bytes at the char boundary at or before `pos`,
    /// stopping on a char boundary.
    Delete { view: u16, pos: u32, len: u32 },
    /// One Sheet with a sequential `Delete` then `Insert` (a replacement).
    Replace {
        view: u16,
        pos: u32,
        len: u32,
        text: String,
    },
    /// `Whole { kind: Text }`: delete every visible byte, then insert `text`.
    WholeText { view: u16, text: String },
    /// `Whole { kind: Binary }`; never enters the Fugue tree.
    WholeBinary { view: u16, bytes: Vec<u8> },
    /// `Meta { mode }`; never enters the Fugue tree.
    Meta { view: u16, mode: u32 },
    /// Undo if the Sheet is ON in the selected View, redo otherwise.
    Toggle { view: u16, sheet: u32 },
    /// Diff against an older live mask of the View (`parents = <older mask>`)
    /// and merge the resulting `STALE_WRITE` Sheet into the current mask.
    StaleWrite {
        view: u16,
        back: u32,
        pos: u32,
        len: u32,
        text: String,
    },
    /// Clone `from`'s mask into a new View id, if `HistoryConfig::views`
    /// permits another View.
    SpawnView { from: u16 },
}

impl Arbitrary for Action {
    type Parameters = ();
    type Strategy = BoxedStrategy<Action>;

    fn arbitrary_with(_: ()) -> Self::Strategy {
        let view = 0u16..4;
        let pos = 0u32..64;
        let len = 0u32..16;
        let back = 1u32..8;
        prop_oneof![
            8 => (view.clone(), pos.clone(), text_strategy())
                .prop_map(|(view, pos, text)| Action::Insert { view, pos, text }),
            4 => (view.clone(), pos.clone(), len.clone())
                .prop_map(|(view, pos, len)| Action::Delete { view, pos, len }),
            4 => (view.clone(), pos.clone(), len.clone(), text_strategy())
                .prop_map(|(view, pos, len, text)| Action::Replace { view, pos, len, text }),
            1 => (view.clone(), text_strategy())
                .prop_map(|(view, text)| Action::WholeText { view, text }),
            1 => (view.clone(), prop::collection::vec(any::<u8>(), 0..=12))
                .prop_map(|(view, bytes)| Action::WholeBinary { view, bytes }),
            1 => (view.clone(), 0u32..=0o777)
                .prop_map(|(view, mode)| Action::Meta { view, mode }),
            4 => (view.clone(), 0u32..64)
                .prop_map(|(view, sheet)| Action::Toggle { view, sheet }),
            3 => (view.clone(), back, pos.clone(), len.clone(), text_strategy())
                .prop_map(|(view, back, pos, len, text)| Action::StaleWrite {
                    view,
                    back,
                    pos,
                    len,
                    text,
                }),
            1 => (0u16..4).prop_map(|from| Action::SpawnView { from }),
        ]
        .boxed()
    }
}

/// Text alphabet: ASCII, a newline, a space, and 2/3/4-byte UTF-8 characters.
fn text_strategy() -> impl Strategy<Value = String> {
    prop::collection::vec(
        prop_oneof![
            Just('a'),
            Just('b'),
            Just('c'),
            Just(' '),
            Just('\n'),
            Just('é'),
            Just('中'),
            Just('𝄞'),
        ],
        0..=6,
    )
    .prop_map(|chars| chars.into_iter().collect())
}

/// One arbitrary [`Action`].
pub fn arb_action() -> impl Strategy<Value = Action> {
    any::<Action>()
}

/// `0..=config.max_actions` arbitrary actions. Shrink this, then call
/// [`interpret`].
pub fn arb_actions(config: HistoryConfig) -> impl Strategy<Value = Vec<Action>> {
    prop::collection::vec(any::<Action>(), 0..=config.max_actions)
}

/// A history generated by interpreting a shrinkable action vector.
pub fn arb_history(config: HistoryConfig) -> impl Strategy<Value = History> {
    arb_actions(config).prop_map(move |actions| interpret(&config, &actions))
}

/// A generated file history and the Views that edited it.
#[derive(Clone, Debug)]
pub struct History {
    pub file: FileId,
    /// Sheets in ascending `SheetId` order; ids are the Lsns of their actions.
    pub sheets: Vec<Sheet>,
    /// Blobs referenced by `Whole` payloads.
    pub blobs: MemBlobs,
    /// Live masks of every View at the end of the history.
    pub views: BTreeMap<ViewId, Mask>,
    /// Every historical live mask: `(lsn, view, mask)`. The initial empty
    /// view-0 mask is recorded at Lsn 0.
    pub live_masks: Vec<(Lsn, ViewId, Mask)>,
}

impl History {
    /// Replays the full history with the reference model.
    pub fn doc(&self) -> Result<ReferenceDoc, OracleError> {
        ReferenceDoc::replay(&self.sheets, &self.blobs)
    }

    /// Projection of a View's live mask, using the reference Fugue model. The
    /// caller decides whether the View's effective kind is text.
    pub fn project(&self, view: ViewId) -> Result<Vec<u8>, OracleError> {
        let mask = self
            .views
            .get(&view)
            .ok_or(OracleError::UnknownView(view))?;
        Ok(self.doc()?.project(mask))
    }

    pub fn sheet(&self, id: SheetId) -> Option<&Sheet> {
        self.sheets
            .binary_search_by_key(&id, |sheet| sheet.id)
            .ok()
            .map(|index| &self.sheets[index])
    }
}

/// Interprets abstract actions into a concrete history.
pub fn interpret(config: &HistoryConfig, actions: &[Action]) -> History {
    let file = DEFAULT_FILE;
    let mut sheets: Vec<Sheet> = Vec::new();
    let mut blobs = MemBlobs::default();
    let mut doc = ReferenceDoc::new(file);
    let mut views: BTreeMap<ViewId, Mask> = BTreeMap::new();
    views.insert(0, Mask::new());
    let mut view_masks: BTreeMap<ViewId, Vec<Mask>> = BTreeMap::new();
    view_masks.insert(0, vec![Mask::new()]);
    let mut live_masks: Vec<(Lsn, ViewId, Mask)> = vec![(0, 0, Mask::new())];
    let mut lsn: Lsn = 0;
    let mut next_view: ViewId = 1;

    for action in actions.iter().take(config.max_actions) {
        lsn += 1;
        match action {
            Action::SpawnView { from } => {
                if views.len() < config.views.max(1) {
                    let source = select_view(*from, &views);
                    let mask = views[&source].clone();
                    let view = next_view;
                    next_view += 1;
                    views.insert(view, mask.clone());
                    view_masks.insert(view, vec![mask.clone()]);
                    live_masks.push((lsn, view, mask));
                }
            }

            Action::Insert { view, pos, text } => {
                let view = select_view(*view, &views);
                let parents = views[&view].clone();
                let projection = doc.project(&parents);
                let str = std::str::from_utf8(&projection)
                    .expect("generator projections stay valid UTF-8");
                let pos = snap_down(str, *pos);
                let bytes = truncate_to_boundary(text, config.max_text_bytes)
                    .as_bytes()
                    .to_vec();
                if !bytes.is_empty() {
                    let sheet = text_sheet(
                        lsn,
                        view,
                        parents,
                        vec![PosOp::Insert {
                            byte_pos: pos,
                            bytes,
                        }],
                        SheetFlags::NONE,
                        None,
                    );
                    commit(&mut doc, &blobs, &mut sheets, sheet);
                    land(&mut views, &mut view_masks, &mut live_masks, view, lsn, lsn);
                }
            }

            Action::Delete { view, pos, len } => {
                let view = select_view(*view, &views);
                let parents = views[&view].clone();
                let projection = doc.project(&parents);
                let str = std::str::from_utf8(&projection)
                    .expect("generator projections stay valid UTF-8");
                let pos = snap_down(str, *pos);
                let len = snap_len(str, pos, *len, config.max_delete_bytes);
                if len > 0 {
                    let sheet = text_sheet(
                        lsn,
                        view,
                        parents,
                        vec![PosOp::Delete {
                            byte_pos: pos,
                            byte_len: len,
                        }],
                        SheetFlags::NONE,
                        None,
                    );
                    commit(&mut doc, &blobs, &mut sheets, sheet);
                    land(&mut views, &mut view_masks, &mut live_masks, view, lsn, lsn);
                }
            }

            Action::Replace {
                view,
                pos,
                len,
                text,
            } => {
                let view = select_view(*view, &views);
                let parents = views[&view].clone();
                let projection = doc.project(&parents);
                let str = std::str::from_utf8(&projection)
                    .expect("generator projections stay valid UTF-8");
                let pos = snap_down(str, *pos);
                let len = snap_len(str, pos, *len, config.max_delete_bytes);
                let bytes = truncate_to_boundary(text, config.max_text_bytes)
                    .as_bytes()
                    .to_vec();
                let ops = replacement_ops(pos, len, bytes);
                if !ops.is_empty() {
                    let sheet = text_sheet(lsn, view, parents, ops, SheetFlags::NONE, None);
                    commit(&mut doc, &blobs, &mut sheets, sheet);
                    land(&mut views, &mut view_masks, &mut live_masks, view, lsn, lsn);
                }
            }

            Action::WholeText { view, text } => {
                let view = select_view(*view, &views);
                let parents = views[&view].clone();
                let bytes = truncate_to_boundary(text, config.max_text_bytes).as_bytes();
                let blob = blobs.put(bytes);
                let sheet = Sheet {
                    id: lsn,
                    file_id: file,
                    parents,
                    actor: view as ActorId,
                    op_group: None,
                    flags: SheetFlags::NONE,
                    stale_base: None,
                    timestamp_ns: lsn,
                    payload: SheetPayload::Whole {
                        blob,
                        size: bytes.len() as u64,
                        kind: ContentKind::Text,
                    },
                };
                commit(&mut doc, &blobs, &mut sheets, sheet);
                land(&mut views, &mut view_masks, &mut live_masks, view, lsn, lsn);
            }

            Action::WholeBinary { view, bytes } => {
                let view = select_view(*view, &views);
                let parents = views[&view].clone();
                // Binary blobs are stored verbatim; the textual size limit
                // only applies to text content.
                let blob = blobs.put(bytes);
                let sheet = Sheet {
                    id: lsn,
                    file_id: file,
                    parents,
                    actor: view as ActorId,
                    op_group: None,
                    flags: SheetFlags::NONE,
                    stale_base: None,
                    timestamp_ns: lsn,
                    payload: SheetPayload::Whole {
                        blob,
                        size: bytes.len() as u64,
                        kind: ContentKind::Binary,
                    },
                };
                commit(&mut doc, &blobs, &mut sheets, sheet);
                land(&mut views, &mut view_masks, &mut live_masks, view, lsn, lsn);
            }

            Action::Meta { view, mode } => {
                let view = select_view(*view, &views);
                let parents = views[&view].clone();
                let sheet = Sheet {
                    id: lsn,
                    file_id: file,
                    parents,
                    actor: view as ActorId,
                    op_group: None,
                    flags: SheetFlags::NONE,
                    stale_base: None,
                    timestamp_ns: lsn,
                    payload: SheetPayload::Meta { mode: *mode },
                };
                commit(&mut doc, &blobs, &mut sheets, sheet);
                land(&mut views, &mut view_masks, &mut live_masks, view, lsn, lsn);
            }

            Action::Toggle { view, sheet } => {
                let view = select_view(*view, &views);
                let mut candidates = Mask::new();
                for mask in &view_masks[&view] {
                    candidates = candidates.union(mask);
                }
                if !candidates.is_empty() {
                    let index = *sheet as usize % candidates.len() as usize;
                    let target = candidates.iter().nth(index).expect("index is in range");
                    let mask = views.get_mut(&view).expect("selected view exists");
                    if mask.contains(target) {
                        mask.remove(target);
                    } else {
                        mask.insert(target);
                    }
                    let current = mask.clone();
                    view_masks
                        .get_mut(&view)
                        .expect("selected view exists")
                        .push(current.clone());
                    live_masks.push((lsn, view, current));
                }
            }

            Action::StaleWrite {
                view,
                back,
                pos,
                len,
                text,
            } => {
                let view = select_view(*view, &views);
                let earlier = &view_masks[&view];
                let steps = 1 + (*back as usize % earlier.len());
                let stale = earlier[earlier.len().saturating_sub(steps)].clone();
                let projection = doc.project(&stale);
                let str = std::str::from_utf8(&projection)
                    .expect("generator projections stay valid UTF-8");
                let pos = snap_down(str, *pos);
                let len = snap_len(str, pos, *len, config.max_delete_bytes);
                let bytes = truncate_to_boundary(text, config.max_text_bytes)
                    .as_bytes()
                    .to_vec();
                let ops = replacement_ops(pos, len, bytes);
                if !ops.is_empty() {
                    let sheet = text_sheet(
                        lsn,
                        view,
                        stale.clone(),
                        ops,
                        SheetFlags::STALE_WRITE,
                        Some(stale),
                    );
                    commit(&mut doc, &blobs, &mut sheets, sheet);
                    // §4.6 step 3 (no hazard): disk is project(current ∪ S_new).
                    let mask = views.get_mut(&view).expect("selected view exists");
                    mask.insert(lsn);
                    let current = mask.clone();
                    view_masks
                        .get_mut(&view)
                        .expect("selected view exists")
                        .push(current.clone());
                    live_masks.push((lsn, view, current));
                }
            }
        }
    }

    History {
        file,
        sheets,
        blobs,
        views,
        live_masks,
    }
}

/// Deterministic View selection from an action hint.
fn select_view(hint: u16, views: &BTreeMap<ViewId, Mask>) -> ViewId {
    let count = views.len();
    *views
        .keys()
        .nth(usize::from(hint) % count)
        .expect("there is always at least one view")
}

fn text_sheet(
    id: SheetId,
    view: ViewId,
    parents: Mask,
    ops: Vec<PosOp>,
    flags: SheetFlags,
    stale_base: Option<Mask>,
) -> Sheet {
    Sheet {
        id,
        file_id: DEFAULT_FILE,
        parents,
        actor: view as ActorId,
        op_group: None,
        flags,
        stale_base,
        timestamp_ns: id,
        payload: SheetPayload::TextOps(ops),
    }
}

/// Delete-then-insert ops for a replacement. The insert position is valid
/// after the delete because deletions do not move the char boundary at `pos`.
fn replacement_ops(pos: usize, len: usize, bytes: Vec<u8>) -> Vec<PosOp> {
    let mut ops = Vec::new();
    if len > 0 {
        ops.push(PosOp::Delete {
            byte_pos: pos,
            byte_len: len,
        });
    }
    if !bytes.is_empty() {
        ops.push(PosOp::Insert {
            byte_pos: pos,
            bytes,
        });
    }
    ops
}

/// Applies one Sheet to the reference document and records it. Generated ops
/// are valid by construction, so a replay error is a generator bug.
fn commit(doc: &mut ReferenceDoc, blobs: &MemBlobs, sheets: &mut Vec<Sheet>, sheet: Sheet) {
    doc.apply_sheet(&sheet, blobs)
        .expect("generator emits ops that are valid against their parents");
    sheets.push(sheet);
}

/// Adds a freshly committed Sheet to a View's mask and records the live mask.
fn land(
    views: &mut BTreeMap<ViewId, Mask>,
    view_masks: &mut BTreeMap<ViewId, Vec<Mask>>,
    live_masks: &mut Vec<(Lsn, ViewId, Mask)>,
    view: ViewId,
    lsn: Lsn,
    sheet: SheetId,
) {
    let mask = views.get_mut(&view).expect("selected view exists");
    mask.insert(sheet);
    let current = mask.clone();
    view_masks
        .get_mut(&view)
        .expect("selected view exists")
        .push(current.clone());
    live_masks.push((lsn, view, current));
}

/// Clamps `pos` into `&str` and backs up to a char boundary.
fn snap_down(str: &str, pos: u32) -> usize {
    let mut pos = (pos as usize).min(str.len());
    while pos > 0 && !str.is_char_boundary(pos) {
        pos -= 1;
    }
    pos
}

/// Clamps a delete length so `[start, start + len)` lies inside `&str`, ends on
/// a char boundary, and is at most `max`.
fn snap_len(str: &str, start: usize, len: u32, max: usize) -> usize {
    let mut len = (len as usize).min(max).min(str.len() - start);
    while len > 0 && !str.is_char_boundary(start + len) {
        len -= 1;
    }
    len
}

/// Truncates `text` to at most `max` bytes on a char boundary.
fn truncate_to_boundary(text: &str, max: usize) -> &str {
    if text.len() <= max {
        return text;
    }
    let mut end = max;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}
