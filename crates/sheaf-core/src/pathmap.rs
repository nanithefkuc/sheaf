//! PathMap, DirOp chains, and path hazards (design §3.7, §3.6.1 #4–#5).
//!
//! Existence and identity live here. Every [`DirOp`] changes one file's path
//! state, and a View's dir [`Mask`] selects the ON DirOps. The ON DirOps of a
//! FileId must form one unbroken chain from that file's root `Link`; a
//! transition that breaks the rule is reported as
//! [`Hazard::PathDependency`], and one that gives a path two live FileIds,
//! makes a path both a file and a directory, or conflicts with a volatile
//! path as [`Hazard::PathCollision`].

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use smallvec::{SmallVec, smallvec};

use crate::dirop::{DirOp, DirOpKind, EntryKind, RelPath};
use crate::hazard::{Hazard, PathDependencyKind};
use crate::ids::{DirOpId, FileId};
use crate::mask::Mask;

/// Every DirOp of one store, indexed by file (design §3.7).
///
/// Ids are WAL Lsns, so appends happen in strictly increasing id order and a
/// parent always has a smaller id than its child. The log records the
/// structural history only; which ops are ON is the per-View dir [`Mask`].
#[derive(Clone, Debug, Default)]
pub struct DirLog {
    /// Per-file ops in ascending id order.
    files: BTreeMap<FileId, Vec<DirOp>>,
    /// `id -> (file, position in that file's op vector)`.
    index: BTreeMap<DirOpId, (FileId, usize)>,
    last_id: Option<DirOpId>,
}

/// A structural violation of the DirOp log (§3.7).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DirLogError {
    #[error("DirOp id {id} is not greater than the previous id {last}")]
    IdNotIncreasing { id: DirOpId, last: DirOpId },
    #[error("the first DirOp of file {file} (id {id}) must be a parentless Link")]
    NotRootLink { file: FileId, id: DirOpId },
    #[error("DirOp {id} of file {file} has no parent but is not the file's root Link")]
    UnexpectedRoot { file: FileId, id: DirOpId },
    #[error("parent {parent} of DirOp {id} does not exist")]
    UnknownParent { id: DirOpId, parent: DirOpId },
    #[error("parent {parent} of DirOp {id} belongs to file {actual}, not {expected}")]
    ParentWrongFile {
        id: DirOpId,
        parent: DirOpId,
        expected: FileId,
        actual: FileId,
    },
    #[error("DirOp {id}: Move.from {from} does not match the parent's path {parent_path:?}")]
    MoveFromMismatch {
        id: DirOpId,
        from: RelPath,
        parent_path: Option<RelPath>,
    },
}

/// A builder rejected the requested DirOp given the current mask (§3.7).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DirBuildError {
    #[error("file {file} is already linked at {path}")]
    AlreadyLinked { file: FileId, path: RelPath },
    #[error("file {file} has no live path in this mask")]
    NotLive { file: FileId },
    #[error("file {file} has DirOps but none are ON; redo its root Link instead")]
    NotInView { file: FileId },
    #[error("file {file} is at {actual}, not at the requested {requested}")]
    WrongPath {
        file: FileId,
        requested: RelPath,
        actual: RelPath,
    },
    #[error("file {file}'s ON DirOps are not one unbroken chain")]
    InvalidState { file: FileId },
    #[error("the dir mask is not one unbroken ON chain per file")]
    InvalidMask,
    #[error("the dir mask contains DirOp {id}, which is not in the log")]
    UnknownDirOp { id: DirOpId },
    #[error("cannot move {from} into itself ({to})")]
    MoveIntoItself { from: RelPath, to: RelPath },
    #[error("got {ids} ids for {moves} directory moves")]
    IdCountMismatch { ids: usize, moves: usize },
    #[error("directory move ids must be strictly increasing")]
    IdsNotIncreasing,
}

/// A dir mask whose ON DirOps are not one unbroken chain per FileId.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PathStateError {
    #[error("dir mask contains DirOp {0}, which is not in the log")]
    UnknownDirOp(DirOpId),
    #[error("dir mask does not give every FileId one unbroken ON chain: {0:?}")]
    Invalid(Vec<Hazard>),
}

impl From<PathStateError> for DirBuildError {
    fn from(error: PathStateError) -> Self {
        match error {
            PathStateError::UnknownDirOp(id) => DirBuildError::UnknownDirOp { id },
            PathStateError::Invalid(_) => DirBuildError::InvalidMask,
        }
    }
}

impl DirLog {
    pub fn new() -> Self {
        Self::default()
    }

    /// Append one WAL DirOp after validating its structural relations:
    /// increasing ids, `parent` set exactly for non-root ops, a same-file
    /// parent, and `Move.from` equal to the parent's resulting path.
    pub fn append(&mut self, op: DirOp) -> Result<(), DirLogError> {
        let id = op.id;
        if let Some(last) = self.last_id {
            if id <= last {
                return Err(DirLogError::IdNotIncreasing { id, last });
            }
        }
        let file = op.file_id;
        match self.files.get(&file) {
            None => {
                if op.parent.is_some() || !matches!(op.kind, DirOpKind::Link { .. }) {
                    return Err(DirLogError::NotRootLink { file, id });
                }
            }
            Some(ops) => {
                let Some(parent) = op.parent else {
                    return Err(DirLogError::UnexpectedRoot { file, id });
                };
                let Some(&(parent_file, parent_idx)) = self.index.get(&parent) else {
                    return Err(DirLogError::UnknownParent { id, parent });
                };
                if parent_file != file {
                    return Err(DirLogError::ParentWrongFile {
                        id,
                        parent,
                        expected: file,
                        actual: parent_file,
                    });
                }
                if let DirOpKind::Move { from, .. } = &op.kind {
                    let parent_path = resulting_path(&ops[parent_idx]);
                    if parent_path != Some(from) {
                        return Err(DirLogError::MoveFromMismatch {
                            id,
                            from: from.clone(),
                            parent_path: parent_path.cloned(),
                        });
                    }
                }
            }
        }
        let idx = self.files.get(&file).map_or(0, Vec::len);
        self.index.insert(id, (file, idx));
        self.files.entry(file).or_default().push(op);
        self.last_id = Some(id);
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    pub fn last_id(&self) -> Option<DirOpId> {
        self.last_id
    }

    pub fn get(&self, id: DirOpId) -> Option<&DirOp> {
        let &(file, idx) = self.index.get(&id)?;
        self.files.get(&file)?.get(idx)
    }

    /// All DirOps of one file, in ascending id order.
    pub fn ops_for(&self, file: FileId) -> &[DirOp] {
        self.files.get(&file).map_or(&[], Vec::as_slice)
    }

    /// Every DirOp in the log, in ascending id order.
    pub fn ops(&self) -> impl DoubleEndedIterator<Item = &DirOp> + '_ {
        self.index.keys().filter_map(|&id| self.get(id))
    }

    /// Path state of a dir mask (§3.7): the live path of every file whose ON
    /// chain ends in a `Link`/`Move`, plus a path index.
    ///
    /// Fails when a file's ON DirOps are not one unbroken chain. `Invalid`
    /// carries the static chain hazards: `OnWithOffParent` for a fragment
    /// root whose parent is OFF, plus `MultipleHeads` when the ON ops leave
    /// more than one head.
    pub fn path_state(&self, mask: &Mask) -> Result<PathState, PathStateError> {
        let analysis = self.analyze(mask).map_err(PathStateError::UnknownDirOp)?;
        if !analysis.hazards.is_empty() {
            return Err(PathStateError::Invalid(analysis.hazards));
        }
        let mut state = PathState::default();
        for (file, scan) in analysis.files {
            if let (Some(path), Some(entry)) = (scan.path, scan.entry) {
                state.insert(
                    file,
                    PathEntry {
                        path: path.clone(),
                        entry,
                        head: scan.head,
                    },
                );
            }
        }
        Ok(state)
    }

    /// Build the `Link` that creates `file` (or re-creates it after an
    /// `Unlink`) in `mask` (§3.7). The caller supplies the WAL id.
    pub fn link(
        &self,
        id: DirOpId,
        file: FileId,
        path: RelPath,
        entry: EntryKind,
        mask: &Mask,
    ) -> Result<DirOp, DirBuildError> {
        let parent = match self.require_chain(file, mask)? {
            None => {
                if self.ops_for(file).is_empty() {
                    None
                } else {
                    return Err(DirBuildError::NotInView { file });
                }
            }
            Some(scan) => match scan.path {
                Some(live) => {
                    return Err(DirBuildError::AlreadyLinked {
                        file,
                        path: live.clone(),
                    });
                }
                None => Some(scan.head),
            },
        };
        Ok(DirOp {
            id,
            file_id: file,
            parent,
            kind: DirOpKind::Link { path, entry },
        })
    }

    /// Build the `Unlink` of a live file in `mask`.
    pub fn unlink(&self, id: DirOpId, file: FileId, mask: &Mask) -> Result<DirOp, DirBuildError> {
        let scan = self
            .require_chain(file, mask)?
            .ok_or(DirBuildError::NotLive { file })?;
        if scan.path.is_none() {
            return Err(DirBuildError::NotLive { file });
        }
        Ok(DirOp {
            id,
            file_id: file,
            parent: Some(scan.head),
            kind: DirOpKind::Unlink,
        })
    }

    /// Build one file `Move` in `mask`; `from` must be the file's live path.
    pub fn move_file(
        &self,
        id: DirOpId,
        file: FileId,
        from: &RelPath,
        to: RelPath,
        mask: &Mask,
    ) -> Result<DirOp, DirBuildError> {
        let scan = self
            .require_chain(file, mask)?
            .ok_or(DirBuildError::NotLive { file })?;
        let actual = scan.path.ok_or(DirBuildError::NotLive { file })?;
        if actual != from {
            return Err(DirBuildError::WrongPath {
                file,
                requested: from.clone(),
                actual: actual.clone(),
            });
        }
        Ok(DirOp {
            id,
            file_id: file,
            parent: Some(scan.head),
            kind: DirOpKind::Move {
                from: actual.clone(),
                to,
            },
        })
    }

    /// Build a directory rename: one `Move` for every live entry at `from` or
    /// beneath it (§3.7). Entries are emitted in ascending `FileId` order and
    /// `ids` is consumed in that order.
    pub fn move_dir(
        &self,
        ids: &[DirOpId],
        from: &RelPath,
        to: &RelPath,
        mask: &Mask,
    ) -> Result<Vec<DirOp>, DirBuildError> {
        if to.starts_with(from) {
            return Err(DirBuildError::MoveIntoItself {
                from: from.clone(),
                to: to.clone(),
            });
        }
        let state = self.path_state(mask)?;
        let entries: Vec<(FileId, &PathEntry)> = state
            .iter()
            .filter(|(_, entry)| entry.path.starts_with(from))
            .collect();
        if entries.len() != ids.len() {
            return Err(DirBuildError::IdCountMismatch {
                ids: ids.len(),
                moves: entries.len(),
            });
        }
        if ids.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(DirBuildError::IdsNotIncreasing);
        }
        let mut ops = Vec::with_capacity(entries.len());
        for ((file, entry), &id) in entries.into_iter().zip(ids) {
            ops.push(DirOp {
                id,
                file_id: file,
                parent: Some(entry.head),
                kind: DirOpKind::Move {
                    from: entry.path.clone(),
                    to: renamed_path(&entry.path, from, to),
                },
            });
        }
        Ok(ops)
    }

    /// ON chain of one file, or `None` when the file has no ON DirOps.
    fn scan_file(&self, file: FileId, mask: &Mask) -> Option<FileScan<'_>> {
        let ops = self.ops_for(file);
        let on: SmallVec<[&DirOp; 8]> = ops.iter().filter(|op| mask.contains(op.id)).collect();
        if on.is_empty() {
            return None;
        }
        let mut path = None;
        let mut entry = None;
        for op in &on {
            match &op.kind {
                DirOpKind::Link { path: p, entry: e } => {
                    path = Some(p);
                    entry = Some(*e);
                }
                DirOpKind::Unlink => {
                    path = None;
                    entry = None;
                }
                DirOpKind::Move { to, .. } => path = Some(to),
            }
        }
        let head = on.last().expect("`on` is non-empty").id;
        // Parent ids always precede child ids, so a single unbroken chain has
        // each ON op parented by the previous ON op. This is the fast path.
        if on[0].parent.is_none() && on.windows(2).all(|pair| pair[1].parent == Some(pair[0].id)) {
            return Some(FileScan {
                head,
                path,
                entry,
                off_parent: SmallVec::new(),
                heads: smallvec![head],
            });
        }
        let mut child_count: HashMap<DirOpId, u32> = HashMap::with_capacity(on.len());
        let mut off_parent = SmallVec::new();
        for op in &on {
            match op.parent {
                Some(parent) if mask.contains(parent) => {
                    *child_count.entry(parent).or_insert(0) += 1;
                }
                Some(_) => off_parent.push(op.id),
                None => {}
            }
        }
        let heads = on
            .iter()
            .filter(|op| !child_count.contains_key(&op.id))
            .map(|op| op.id)
            .collect();
        Some(FileScan {
            head,
            path,
            entry,
            off_parent,
            heads,
        })
    }

    /// Scan the file's ON chain, rejecting a chain that is already invalid.
    fn require_chain(
        &self,
        file: FileId,
        mask: &Mask,
    ) -> Result<Option<FileScan<'_>>, DirBuildError> {
        match self.scan_file(file, mask) {
            None => Ok(None),
            Some(scan) if scan.is_valid() => Ok(Some(scan)),
            Some(_) => Err(DirBuildError::InvalidState { file }),
        }
    }

    /// Scan every file with an ON DirOp, collecting static chain hazards.
    fn analyze(&self, mask: &Mask) -> Result<MaskAnalysis<'_>, DirOpId> {
        let mut files = Vec::new();
        for id in mask.iter() {
            let Some(&(file, _)) = self.index.get(&id) else {
                return Err(id);
            };
            files.push(file);
        }
        files.sort_unstable();
        files.dedup();
        let mut scans = BTreeMap::new();
        let mut hazards = Vec::new();
        for file in files {
            let Some(scan) = self.scan_file(file, mask) else {
                continue;
            };
            if scan.is_valid() {
                scans.insert(file, scan);
            } else {
                push_static_hazards(&mut hazards, file, &scan);
            }
        }
        hazards.sort();
        Ok(MaskAnalysis {
            files: scans,
            hazards,
        })
    }

    /// `true` when some ON DirOp is a descendant of `id` (§3.6.1 #5).
    fn has_on_descendant(&self, id: DirOpId, mask: &Mask) -> bool {
        let Some(&(file, _)) = self.index.get(&id) else {
            return false;
        };
        let mut children: HashMap<DirOpId, SmallVec<[DirOpId; 4]>> = HashMap::new();
        for op in self.ops_for(file) {
            if let Some(parent) = op.parent {
                children.entry(parent).or_default().push(op.id);
            }
        }
        let mut stack: SmallVec<[DirOpId; 8]> = smallvec![id];
        while let Some(current) = stack.pop() {
            if let Some(kids) = children.get(&current) {
                for &kid in kids {
                    if mask.contains(kid) {
                        return true;
                    }
                    stack.push(kid);
                }
            }
        }
        false
    }
}

/// Path state of one dir mask (§3.7): every live file's path plus a
/// path-to-FileId index.
///
/// When two files claim one path (a state no transaction may commit, see
/// [`Hazard::PathCollision`]) [`PathState::iter`] keeps both and
/// [`PathState::owner`] returns the lowest FileId deterministically.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PathState {
    entries: BTreeMap<FileId, PathEntry>,
    by_path: BTreeMap<RelPath, FileId>,
}

/// One live FileId and the head of its ON DirOp chain (§3.7).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PathEntry {
    pub path: RelPath,
    pub entry: EntryKind,
    pub head: DirOpId,
}

impl PathState {
    fn insert(&mut self, file: FileId, entry: PathEntry) {
        self.by_path.entry(entry.path.clone()).or_insert(file);
        self.entries.insert(file, entry);
    }

    pub fn get(&self, file: FileId) -> Option<&PathEntry> {
        self.entries.get(&file)
    }

    /// Live path of `file`, or `None` when it is unlinked or absent.
    pub fn path_of(&self, file: FileId) -> Option<&RelPath> {
        self.entries.get(&file).map(|entry| &entry.path)
    }

    /// The FileId that owns `path` (lowest id if a collision is present).
    pub fn owner(&self, path: &RelPath) -> Option<FileId> {
        self.by_path.get(path).copied()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Live entries in ascending FileId order.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (FileId, &PathEntry)> + '_ {
        self.entries.iter().map(|(&file, entry)| (file, entry))
    }

    /// The path index, in ascending path order.
    pub fn paths(&self) -> impl Iterator<Item = (&RelPath, FileId)> + '_ {
        self.by_path.iter().map(|(path, &file)| (path, file))
    }
}

/// Transition hazards for dir masks (§3.6.1 #4–#5, §3.7).
///
/// Reports every `PathDependency` and `PathCollision` the transition
/// `old -> new` would introduce. A `PathCollision` covers two live entries on
/// one path, a live `File` entry that is an ancestor of another live entry
/// (a path cannot be both a file and a directory), and `occupied` paths that
/// conflict with a newly live tracked path. `occupied` holds volatile or
/// untracked paths; a file that merely stays on its path does not collide.
/// Output is sorted and deduplicated.
pub fn check_transition(
    log: &DirLog,
    old: &Mask,
    new: &Mask,
    occupied: &BTreeSet<RelPath>,
) -> Vec<Hazard> {
    let mut hazards = Vec::new();

    // Turning OFF a DirOp that still has an ON descendant (§3.6.1 #5).
    for id in old.difference(new).iter() {
        if log.has_on_descendant(id, new) {
            if let Some(op) = log.get(id) {
                hazards.push(Hazard::PathDependency {
                    file: op.file_id,
                    dirop: id,
                    kind: PathDependencyKind::OffWithOnDescendant,
                });
            }
        }
    }

    // Turning ON a DirOp whose parent is OFF (§3.6.1 #5).
    for id in new.difference(old).iter() {
        if let Some(op) = log.get(id) {
            if let Some(parent) = op.parent {
                if !new.contains(parent) {
                    hazards.push(Hazard::PathDependency {
                        file: op.file_id,
                        dirop: id,
                        kind: PathDependencyKind::OnWithOffParent,
                    });
                }
            }
        }
    }

    let analysis = log
        .analyze(new)
        .expect("dir masks passed to check_transition are subsets of the log");
    // MultipleHeads is a property of the new mask itself, not of one delta.
    for hazard in &analysis.hazards {
        if matches!(
            hazard,
            Hazard::PathDependency {
                kind: PathDependencyKind::MultipleHeads,
                ..
            }
        ) {
            hazards.push(hazard.clone());
        }
    }

    if analysis.hazards.is_empty() {
        // The new path state is well defined; check the tree shape, path
        // uniqueness, and volatile occupancy (§3.7).
        let mut live: Vec<(&RelPath, FileId, EntryKind)> = analysis
            .files
            .iter()
            .filter_map(|(&file, scan)| {
                scan.path
                    .zip(scan.entry)
                    .map(|(path, entry)| (path, file, entry))
            })
            .collect();
        live.sort_unstable_by(|a, b| path_cmp(a.0, b.0).then_with(|| a.1.cmp(&b.1)));

        let old_analysis = log.analyze(old).ok();
        let mut collisions: BTreeMap<RelPath, BTreeSet<FileId>> = BTreeMap::new();

        // One path, two live FileIds.
        let mut index = 0;
        while index < live.len() {
            let mut end = index + 1;
            while end < live.len() && live[end].0 == live[index].0 {
                end += 1;
            }
            if end - index > 1 {
                collisions
                    .entry(live[index].0.clone())
                    .or_default()
                    .extend(live[index..end].iter().map(|&(_, file, _)| file));
            }
            index = end;
        }

        // A live `File` cannot be an ancestor of any other live entry: the
        // path would have to be both a file and a directory. Component-order
        // sorting keeps every ancestor immediately above its descendants, so
        // a stack holds the current ancestor chain.
        let mut stack: Vec<(&RelPath, FileId, EntryKind)> = Vec::new();
        for &(path, file, kind) in &live {
            while let Some(top) = stack.last() {
                if path.starts_with(top.0) {
                    break;
                }
                stack.pop();
            }
            for &(ancestor, ancestor_file, ancestor_kind) in &stack {
                if ancestor != path && ancestor_kind == EntryKind::File {
                    let files = collisions.entry(ancestor.clone()).or_default();
                    files.insert(ancestor_file);
                    files.insert(file);
                }
            }
            stack.push((path, file, kind));
        }

        // Volatile paths block a newly live tracked path when they are it, an
        // ancestor of it, or (for a tracked `File`) below it.
        let mut occupied_sorted: Vec<&RelPath> = occupied.iter().collect();
        occupied_sorted.sort_unstable_by(|a, b| path_cmp(a, b));
        let occupied_lookup: HashMap<&str, &RelPath> =
            occupied.iter().map(|path| (path.as_str(), path)).collect();
        for &(path, file, kind) in &live {
            let was_there = old_analysis
                .as_ref()
                .and_then(|analysis| analysis.files.get(&file))
                .and_then(|scan| scan.path)
                .is_some_and(|old_path| old_path == path);
            if was_there {
                continue;
            }
            // The occupied path itself.
            if occupied.contains(path) {
                collisions.entry(path.clone()).or_default().insert(file);
            }
            // An occupied strict ancestor.
            let mut start = 0;
            while let Some(offset) = path.as_str()[start..].find('/') {
                let end = start + offset;
                if let Some(&ancestor) = occupied_lookup.get(&path.as_str()[..end]) {
                    collisions.entry(ancestor.clone()).or_default().insert(file);
                }
                start = end + 1;
            }
            // A tracked `File` strictly above an occupied path.
            if kind == EntryKind::File {
                let mut position = occupied_sorted
                    .partition_point(|occupied| path_cmp(occupied, path) == Ordering::Less);
                while position < occupied_sorted.len() && occupied_sorted[position] == path {
                    position += 1;
                }
                if let Some(&descendant) = occupied_sorted.get(position) {
                    if descendant.starts_with(path) {
                        collisions.entry(path.clone()).or_default().insert(file);
                    }
                }
            }
        }

        for (path, files) in collisions {
            hazards.push(Hazard::PathCollision {
                path,
                files: files.into_iter().collect(),
            });
        }
    }

    hazards.sort();
    hazards.dedup();
    hazards
}

/// Apply the `Cascade` policy to a dir mask (§3.6.2, §3.7): turn `off` every
/// listed DirOp plus all of its ON descendants, so no file is left with a
/// broken ON chain.
///
/// The result is chain-valid, not necessarily collision-free: reverting a
/// `Move` restores the old path, which another file may have taken since.
pub fn cascade_off(log: &DirLog, mask: &Mask, off: &[DirOpId]) -> Mask {
    let mut result = mask.clone();
    let mut child_maps: HashMap<FileId, HashMap<DirOpId, SmallVec<[DirOpId; 4]>>> = HashMap::new();
    for &root in off {
        result.remove(root);
        let Some(&(file, _)) = log.index.get(&root) else {
            continue;
        };
        let children = child_maps.entry(file).or_insert_with(|| {
            let mut map: HashMap<DirOpId, SmallVec<[DirOpId; 4]>> = HashMap::new();
            for op in log.ops_for(file) {
                if let Some(parent) = op.parent {
                    map.entry(parent).or_default().push(op.id);
                }
            }
            map
        });
        let mut stack: SmallVec<[DirOpId; 8]> = smallvec![root];
        while let Some(current) = stack.pop() {
            if let Some(kids) = children.get(&current) {
                for &kid in kids {
                    result.remove(kid);
                    stack.push(kid);
                }
            }
        }
    }
    result
}

struct MaskAnalysis<'a> {
    /// Files whose ON chain is valid, keyed by ascending FileId.
    files: BTreeMap<FileId, FileScan<'a>>,
    /// Static chain hazards: `OnWithOffParent` for fragment roots and
    /// `MultipleHeads` for files left with more than one head.
    hazards: Vec<Hazard>,
}

/// One file's ON DirOps. Borrowed paths keep [`DirLog::path_state`] allocation
/// free apart from the returned state itself.
struct FileScan<'a> {
    head: DirOpId,
    /// Resulting path of `head`; `None` when the head is an `Unlink`.
    path: Option<&'a RelPath>,
    entry: Option<EntryKind>,
    /// ON ops whose parent is not ON.
    off_parent: SmallVec<[DirOpId; 4]>,
    /// ON ops with no ON child.
    heads: SmallVec<[DirOpId; 4]>,
}

impl FileScan<'_> {
    fn is_valid(&self) -> bool {
        self.off_parent.is_empty() && self.heads.len() == 1
    }
}

fn push_static_hazards(hazards: &mut Vec<Hazard>, file: FileId, scan: &FileScan<'_>) {
    for &dirop in &scan.off_parent {
        hazards.push(Hazard::PathDependency {
            file,
            dirop,
            kind: PathDependencyKind::OnWithOffParent,
        });
    }
    if scan.heads.len() > 1 {
        for &dirop in &scan.heads {
            hazards.push(Hazard::PathDependency {
                file,
                dirop,
                kind: PathDependencyKind::MultipleHeads,
            });
        }
    }
}

/// Component-wise path order: every ancestor sorts immediately before all of
/// its descendants (`a` < `a/b` < `a/b/c` < `a.txt`), unlike byte order.
fn path_cmp(a: &RelPath, b: &RelPath) -> Ordering {
    a.as_str().split('/').cmp(b.as_str().split('/'))
}

fn resulting_path(op: &DirOp) -> Option<&RelPath> {
    match &op.kind {
        DirOpKind::Link { path, .. } => Some(path),
        DirOpKind::Move { to, .. } => Some(to),
        DirOpKind::Unlink => None,
    }
}

fn renamed_path(old: &RelPath, from: &RelPath, to: &RelPath) -> RelPath {
    if old == from {
        return to.clone();
    }
    let suffix = &old.as_str()[from.as_str().len()..];
    RelPath::new(format!("{}{suffix}", to.as_str()))
        .expect("a valid path prefix renamed onto a valid path stays valid")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hazard::{Hazard, PathDependencyKind};
    use crate::ids::{DirOpId, FileId};

    fn p(path: &str) -> RelPath {
        RelPath::new(path).expect("test path is valid")
    }

    fn op(id: DirOpId, file: FileId, parent: Option<DirOpId>, kind: DirOpKind) -> DirOp {
        DirOp {
            id,
            file_id: file,
            parent,
            kind,
        }
    }

    fn link(id: DirOpId, file: FileId, path: &str, entry: EntryKind) -> DirOp {
        op(
            id,
            file,
            None,
            DirOpKind::Link {
                path: p(path),
                entry,
            },
        )
    }

    fn push(log: &mut DirLog, mask: &mut Mask, dir_op: DirOp) -> DirOpId {
        let id = dir_op.id;
        log.append(dir_op).expect("test DirOp is valid");
        mask.insert(id);
        id
    }

    fn chain_log() -> (DirLog, Mask) {
        let mut log = DirLog::new();
        let mut mask = Mask::new();
        let link_op = log.link(1, 1, p("a.rs"), EntryKind::File, &mask).unwrap();
        push(&mut log, &mut mask, link_op);
        let move_op = log.move_file(2, 1, &p("a.rs"), p("b.rs"), &mask).unwrap();
        push(&mut log, &mut mask, move_op);
        let move_op = log.move_file(3, 1, &p("b.rs"), p("c.rs"), &mask).unwrap();
        push(&mut log, &mut mask, move_op);
        (log, mask)
    }

    fn dependency(file: FileId, dirop: DirOpId, kind: PathDependencyKind) -> Hazard {
        Hazard::PathDependency { file, dirop, kind }
    }

    fn collision(path: &str, files: &[FileId]) -> Hazard {
        Hazard::PathCollision {
            path: p(path),
            files: files.to_vec(),
        }
    }

    // ----- append -------------------------------------------------------

    #[test]
    fn path_component_order_groups_descendants() {
        let mut paths = [p("a.txt"), p("a/b"), p("a"), p("a/b/c"), p("a2")];
        paths.sort_by(path_cmp);
        assert_eq!(paths, [p("a"), p("a/b"), p("a/b/c"), p("a.txt"), p("a2")]);
    }

    #[test]
    fn append_validates_root_and_increasing_ids() {
        let mut log = DirLog::new();
        assert!(log.is_empty());
        assert_eq!(log.last_id(), None);

        assert_eq!(
            log.append(op(1, 1, None, DirOpKind::Unlink)),
            Err(DirLogError::NotRootLink { file: 1, id: 1 })
        );
        assert_eq!(
            log.append(op(
                1,
                1,
                None,
                DirOpKind::Move {
                    from: p("a"),
                    to: p("b")
                }
            )),
            Err(DirLogError::NotRootLink { file: 1, id: 1 })
        );
        assert_eq!(
            log.append(op(
                1,
                1,
                Some(9),
                DirOpKind::Link {
                    path: p("a"),
                    entry: EntryKind::File
                }
            )),
            Err(DirLogError::NotRootLink { file: 1, id: 1 })
        );

        log.append(link(1, 1, "a", EntryKind::File)).unwrap();
        assert_eq!(
            log.append(link(1, 1, "b", EntryKind::File)),
            Err(DirLogError::IdNotIncreasing { id: 1, last: 1 })
        );
        assert_eq!(
            log.append(link(2, 1, "b", EntryKind::File)),
            Err(DirLogError::UnexpectedRoot { file: 1, id: 2 })
        );
        assert_eq!(log.len(), 1);
        assert_eq!(log.last_id(), Some(1));
    }

    #[test]
    fn append_validates_parent_relation() {
        let mut log = DirLog::new();
        log.append(link(1, 1, "a", EntryKind::File)).unwrap();
        log.append(link(2, 2, "b", EntryKind::File)).unwrap();

        assert_eq!(
            log.append(op(3, 1, Some(99), DirOpKind::Unlink)),
            Err(DirLogError::UnknownParent { id: 3, parent: 99 })
        );
        assert_eq!(
            log.append(op(3, 1, Some(2), DirOpKind::Unlink)),
            Err(DirLogError::ParentWrongFile {
                id: 3,
                parent: 2,
                expected: 1,
                actual: 2
            })
        );
        assert_eq!(
            log.append(op(
                3,
                1,
                Some(1),
                DirOpKind::Move {
                    from: p("b"),
                    to: p("c")
                }
            )),
            Err(DirLogError::MoveFromMismatch {
                id: 3,
                from: p("b"),
                parent_path: Some(p("a"))
            })
        );
        assert_eq!(
            log.append(op(
                3,
                1,
                Some(1),
                DirOpKind::Move {
                    from: p("a"),
                    to: p("c")
                }
            )),
            Ok(())
        );

        log.append(op(4, 1, Some(3), DirOpKind::Unlink)).unwrap();
        assert_eq!(
            log.append(op(
                5,
                1,
                Some(4),
                DirOpKind::Move {
                    from: p("a"),
                    to: p("b")
                }
            )),
            Err(DirLogError::MoveFromMismatch {
                id: 5,
                from: p("a"),
                parent_path: None
            })
        );
    }

    #[test]
    fn log_accessors_iterate_in_id_order() {
        let (log, _) = chain_log();
        assert_eq!(log.len(), 3);
        assert_eq!(log.last_id(), Some(3));
        assert_eq!(log.get(2).unwrap().file_id, 1);
        assert_eq!(log.get(9), None);
        let ids: Vec<_> = log.ops().map(|op| op.id).collect();
        assert_eq!(ids, vec![1, 2, 3]);
        let ids: Vec<_> = log.ops_for(1).iter().map(|op| op.id).collect();
        assert_eq!(ids, vec![1, 2, 3]);
        assert!(log.ops_for(42).is_empty());

        let mut other = DirLog::new();
        other.append(link(1, 7, "x", EntryKind::Dir)).unwrap();
        other.append(link(2, 8, "y", EntryKind::File)).unwrap();
        let ids: Vec<_> = other.ops().map(|op| op.id).collect();
        assert_eq!(ids, vec![1, 2]);
    }

    // ----- path state ---------------------------------------------------

    #[test]
    fn path_state_tracks_link_unlink_relink() {
        let mut log = DirLog::new();
        let mut mask = Mask::new();
        let link_op = log.link(1, 1, p("a.rs"), EntryKind::File, &mask).unwrap();
        push(&mut log, &mut mask, link_op);
        let unlink_op = log.unlink(2, 1, &mask).unwrap();
        push(&mut log, &mut mask, unlink_op);
        let relink_op = log.link(3, 1, p("b.rs"), EntryKind::Dir, &mask).unwrap();
        push(&mut log, &mut mask, relink_op);

        let state = log.path_state(&mask).unwrap();
        assert_eq!(state.len(), 1);
        let entry = state.get(1).unwrap();
        assert_eq!(entry.path, p("b.rs"));
        assert_eq!(entry.entry, EntryKind::Dir);
        assert_eq!(entry.head, 3);
        assert_eq!(state.owner(&p("b.rs")), Some(1));
        assert_eq!(state.paths().collect::<Vec<_>>(), vec![(&p("b.rs"), 1)]);

        let mut unlinked = mask.clone();
        unlinked.remove(3);
        unlinked.remove(2);
        assert_eq!(
            log.path_state(&unlinked).unwrap().path_of(1),
            Some(&p("a.rs"))
        );

        let mut only_unlink = mask.clone();
        only_unlink.remove(3);
        let state = log.path_state(&only_unlink).unwrap();
        assert_eq!(state.path_of(1), None);
        assert!(state.is_empty());

        assert_eq!(log.path_state(&Mask::new()).unwrap(), PathState::default());
    }

    #[test]
    fn path_state_rejects_unknown_ids() {
        let (log, _) = chain_log();
        let mut mask = Mask::new();
        mask.insert(42);
        assert_eq!(log.path_state(&mask), Err(PathStateError::UnknownDirOp(42)));
    }

    #[test]
    fn path_state_rejects_off_parent_and_forks() {
        let (log, mask) = chain_log();
        let mut only_move = Mask::new();
        only_move.insert(3);
        assert_eq!(
            log.path_state(&only_move),
            Err(PathStateError::Invalid(vec![dependency(
                1,
                3,
                PathDependencyKind::OnWithOffParent
            )]))
        );

        let mut fork_log = DirLog::new();
        fork_log.append(link(1, 1, "a", EntryKind::File)).unwrap();
        fork_log
            .append(op(
                2,
                1,
                Some(1),
                DirOpKind::Move {
                    from: p("a"),
                    to: p("b"),
                },
            ))
            .unwrap();
        fork_log
            .append(op(
                3,
                1,
                Some(1),
                DirOpKind::Move {
                    from: p("a"),
                    to: p("c"),
                },
            ))
            .unwrap();
        let fork = Mask::from_iter([1, 2, 3]);
        assert_eq!(
            fork_log.path_state(&fork),
            Err(PathStateError::Invalid(vec![
                dependency(1, 2, PathDependencyKind::MultipleHeads),
                dependency(1, 3, PathDependencyKind::MultipleHeads),
            ]))
        );
        let mut prefix = fork.clone();
        prefix.remove(3);
        assert_eq!(
            fork_log.path_state(&prefix).unwrap().path_of(1),
            Some(&p("b"))
        );
        assert_eq!(log.path_state(&mask).unwrap().path_of(1), Some(&p("c.rs")));
    }

    // ----- builders -----------------------------------------------------

    #[test]
    fn builders_guard_link_unlink_and_move() {
        let mut log = DirLog::new();
        let mut mask = Mask::new();
        let link_op = log.link(1, 1, p("a"), EntryKind::File, &mask).unwrap();
        assert_eq!(link_op.parent, None);
        push(&mut log, &mut mask, link_op);

        assert_eq!(
            log.link(2, 1, p("b"), EntryKind::File, &mask),
            Err(DirBuildError::AlreadyLinked {
                file: 1,
                path: p("a")
            })
        );
        let unlink_op = log.unlink(2, 1, &mask).unwrap();
        assert_eq!(unlink_op.parent, Some(1));
        push(&mut log, &mut mask, unlink_op);

        assert_eq!(
            log.unlink(3, 1, &mask),
            Err(DirBuildError::NotLive { file: 1 })
        );
        assert_eq!(
            log.move_file(3, 1, &p("a"), p("b"), &mask),
            Err(DirBuildError::NotLive { file: 1 })
        );

        let relink_op = log.link(3, 1, p("b"), EntryKind::Dir, &mask).unwrap();
        assert_eq!(relink_op.parent, Some(2));
        push(&mut log, &mut mask, relink_op);
        assert_eq!(
            log.path_state(&mask).unwrap().get(1).unwrap().entry,
            EntryKind::Dir
        );

        let move_op = log.move_file(4, 1, &p("b"), p("c"), &mask).unwrap();
        assert_eq!(move_op.parent, Some(3));
        push(&mut log, &mut mask, move_op);
        assert_eq!(log.path_state(&mask).unwrap().path_of(1), Some(&p("c")));
        assert_eq!(
            log.move_file(5, 1, &p("a"), p("d"), &mask),
            Err(DirBuildError::WrongPath {
                file: 1,
                requested: p("a"),
                actual: p("c")
            })
        );

        let empty = Mask::new();
        assert_eq!(
            log.link(5, 1, p("z"), EntryKind::File, &empty),
            Err(DirBuildError::NotInView { file: 1 })
        );
        assert_eq!(
            log.unlink(5, 1, &empty),
            Err(DirBuildError::NotLive { file: 1 })
        );
        assert_eq!(
            log.link(5, 2, p("z"), EntryKind::File, &empty)
                .unwrap()
                .parent,
            None
        );
    }

    #[test]
    fn builders_reject_already_invalid_chains() {
        let mut log = DirLog::new();
        log.append(link(1, 1, "a", EntryKind::File)).unwrap();
        log.append(op(
            2,
            1,
            Some(1),
            DirOpKind::Move {
                from: p("a"),
                to: p("b"),
            },
        ))
        .unwrap();
        let mut broken = Mask::new();
        broken.insert(2);

        assert_eq!(
            log.link(3, 1, p("c"), EntryKind::File, &broken),
            Err(DirBuildError::InvalidState { file: 1 })
        );
        assert_eq!(
            log.unlink(3, 1, &broken),
            Err(DirBuildError::InvalidState { file: 1 })
        );
        assert_eq!(
            log.move_file(3, 1, &p("b"), p("c"), &broken),
            Err(DirBuildError::InvalidState { file: 1 })
        );
    }

    fn dir_log() -> (DirLog, Mask) {
        let mut log = DirLog::new();
        let mut mask = Mask::new();
        let entries = [
            (1, 10, "src/a.rs", EntryKind::File),
            (2, 20, "src/sub/b.rs", EntryKind::File),
            (3, 30, "src/sub", EntryKind::Dir),
            (4, 40, "src", EntryKind::Dir),
            (5, 50, "other.txt", EntryKind::File),
        ];
        for (id, file, path, entry) in entries {
            let link_op = log.link(id, file, p(path), entry, &mask).unwrap();
            push(&mut log, &mut mask, link_op);
        }
        (log, mask)
    }

    #[test]
    fn move_dir_maps_every_entry_under_the_prefix() {
        let (log, mask) = dir_log();
        let moves = log
            .move_dir(&[60, 61, 62, 63], &p("src"), &p("lib"), &mask)
            .unwrap();
        assert_eq!(
            moves,
            vec![
                op(
                    60,
                    10,
                    Some(1),
                    DirOpKind::Move {
                        from: p("src/a.rs"),
                        to: p("lib/a.rs")
                    }
                ),
                op(
                    61,
                    20,
                    Some(2),
                    DirOpKind::Move {
                        from: p("src/sub/b.rs"),
                        to: p("lib/sub/b.rs")
                    }
                ),
                op(
                    62,
                    30,
                    Some(3),
                    DirOpKind::Move {
                        from: p("src/sub"),
                        to: p("lib/sub")
                    }
                ),
                op(
                    63,
                    40,
                    Some(4),
                    DirOpKind::Move {
                        from: p("src"),
                        to: p("lib")
                    }
                ),
            ]
        );

        let mut moved_log = log.clone();
        let mut moved = mask.clone();
        for dir_op in moves {
            push(&mut moved_log, &mut moved, dir_op);
        }
        let state = moved_log.path_state(&moved).unwrap();
        assert_eq!(state.len(), 5);
        assert_eq!(state.path_of(10), Some(&p("lib/a.rs")));
        assert_eq!(state.path_of(20), Some(&p("lib/sub/b.rs")));
        assert_eq!(state.path_of(30), Some(&p("lib/sub")));
        assert_eq!(state.path_of(40), Some(&p("lib")));
        assert_eq!(state.path_of(50), Some(&p("other.txt")));
        assert_eq!(state.owner(&p("src/a.rs")), None);
    }

    #[test]
    fn move_dir_rejects_bad_requests() {
        let (log, mask) = dir_log();
        assert_eq!(
            log.move_dir(&[60], &p("src"), &p("lib"), &mask),
            Err(DirBuildError::IdCountMismatch { ids: 1, moves: 4 })
        );
        assert_eq!(
            log.move_dir(&[60, 61, 61, 62], &p("src"), &p("lib"), &mask),
            Err(DirBuildError::IdsNotIncreasing)
        );
        assert_eq!(
            log.move_dir(&[60, 61, 62, 63], &p("src"), &p("src/inner"), &mask),
            Err(DirBuildError::MoveIntoItself {
                from: p("src"),
                to: p("src/inner")
            })
        );
        assert_eq!(log.move_dir(&[], &p("nope"), &p("else"), &mask), Ok(vec![]));

        let mut log = log;
        log.append(op(
            6,
            10,
            Some(1),
            DirOpKind::Move {
                from: p("src/a.rs"),
                to: p("src/c.rs"),
            },
        ))
        .unwrap();
        let broken = Mask::from_iter([6]);
        assert_eq!(
            log.move_dir(&[], &p("src"), &p("lib"), &broken),
            Err(DirBuildError::InvalidMask)
        );
        let mut unknown = mask.clone();
        unknown.insert(999);
        assert_eq!(
            log.move_dir(&[], &p("src"), &p("lib"), &unknown),
            Err(DirBuildError::UnknownDirOp { id: 999 })
        );
    }

    // ----- check_transition --------------------------------------------

    #[test]
    fn check_transition_reports_off_with_on_descendant() {
        let (log, mask) = chain_log();
        let mut new = mask.clone();
        new.remove(2);
        let hazards = check_transition(&log, &mask, &new, &BTreeSet::new());
        assert_eq!(
            hazards,
            vec![
                dependency(1, 1, PathDependencyKind::MultipleHeads),
                dependency(1, 2, PathDependencyKind::OffWithOnDescendant),
                dependency(1, 3, PathDependencyKind::MultipleHeads),
            ]
        );
    }

    #[test]
    fn check_transition_reports_on_with_off_parent() {
        let (log, mask) = chain_log();
        let mut old = Mask::new();
        old.insert(1);
        let mut new = old.clone();
        new.insert(3);
        assert_eq!(
            check_transition(&log, &old, &new, &BTreeSet::new()),
            vec![
                dependency(1, 1, PathDependencyKind::MultipleHeads),
                dependency(1, 3, PathDependencyKind::OnWithOffParent),
                dependency(1, 3, PathDependencyKind::MultipleHeads),
            ]
        );
        assert_eq!(mask, Mask::from_iter([1, 2, 3]));
    }

    #[test]
    fn check_transition_reports_forks() {
        let mut log = DirLog::new();
        log.append(link(1, 1, "a", EntryKind::File)).unwrap();
        log.append(op(
            2,
            1,
            Some(1),
            DirOpKind::Move {
                from: p("a"),
                to: p("b"),
            },
        ))
        .unwrap();
        log.append(op(
            3,
            1,
            Some(1),
            DirOpKind::Move {
                from: p("a"),
                to: p("c"),
            },
        ))
        .unwrap();
        let old = Mask::from_iter([1, 2]);
        let new = Mask::from_iter([1, 2, 3]);
        assert_eq!(
            check_transition(&log, &old, &new, &BTreeSet::new()),
            vec![
                dependency(1, 2, PathDependencyKind::MultipleHeads),
                dependency(1, 3, PathDependencyKind::MultipleHeads),
            ]
        );
    }

    #[test]
    fn check_transition_reports_path_collisions() {
        let mut log = DirLog::new();
        let empty = Mask::new();
        let link_one = log.link(1, 1, p("a"), EntryKind::File, &empty).unwrap();
        log.append(link_one).unwrap();
        let mut one = Mask::new();
        one.insert(1);
        let unlink_one = log.unlink(2, 1, &one).unwrap();
        log.append(unlink_one).unwrap();
        let mut unlinked = one.clone();
        unlinked.insert(2);
        let link_two = log.link(3, 2, p("b"), EntryKind::File, &unlinked).unwrap();
        log.append(link_two).unwrap();
        let mut two_live = unlinked.clone();
        two_live.insert(3);
        let move_two = log.move_file(4, 2, &p("b"), p("a"), &two_live).unwrap();
        log.append(move_two).unwrap();

        // `1` is unlinked and `2` sits at `a`; turning the Unlink OFF puts
        // `1` back at `a` next to `2`.
        let old = Mask::from_iter([1, 2, 3, 4]);
        let new = Mask::from_iter([1, 3, 4]);
        assert_eq!(
            check_transition(&log, &old, &new, &BTreeSet::new()),
            vec![collision("a", &[1, 2])]
        );
    }

    #[test]
    fn check_transition_checks_volatile_occupancy() {
        let mut log = DirLog::new();
        let empty = Mask::new();
        let link_op = log.link(1, 1, p(".env"), EntryKind::File, &empty).unwrap();
        log.append(link_op).unwrap();
        let mut new = Mask::new();
        new.insert(1);
        let occupied = BTreeSet::from([p(".env")]);

        assert_eq!(
            check_transition(&log, &empty, &new, &occupied),
            vec![collision(".env", &[1])]
        );
        assert!(check_transition(&log, &new, &new, &occupied).is_empty());
    }

    #[test]
    fn check_transition_output_is_sorted_and_deterministic() {
        let mut log = DirLog::new();
        let mut mask = Mask::new();
        for dir_op in [
            link(1, 1, "a", EntryKind::File),
            op(
                2,
                1,
                Some(1),
                DirOpKind::Move {
                    from: p("a"),
                    to: p("b"),
                },
            ),
            op(
                3,
                1,
                Some(2),
                DirOpKind::Move {
                    from: p("b"),
                    to: p("c"),
                },
            ),
            link(4, 2, "x", EntryKind::File),
            op(
                5,
                2,
                Some(4),
                DirOpKind::Move {
                    from: p("x"),
                    to: p("y"),
                },
            ),
        ] {
            log.append(dir_op.clone()).unwrap();
            mask.insert(dir_op.id);
        }
        let mut old = mask.clone();
        old.remove(5);
        let mut new = mask.clone();
        new.remove(2);
        let first = check_transition(&log, &old, &new, &BTreeSet::new());
        let second = check_transition(&log, &old, &new, &BTreeSet::new());
        assert_eq!(first, second);
        assert!(first.windows(2).all(|pair| pair[0] <= pair[1]));
        assert!(first.contains(&dependency(1, 2, PathDependencyKind::OffWithOnDescendant)));
    }

    #[test]
    fn check_transition_accepts_empty_transition() {
        let (log, mask) = chain_log();
        assert!(check_transition(&log, &mask, &mask, &BTreeSet::new()).is_empty());
        assert!(check_transition(&log, &Mask::new(), &Mask::new(), &BTreeSet::new()).is_empty());
    }

    // ----- cascade ------------------------------------------------------

    #[test]
    fn cascade_off_turns_off_descendants() {
        let (log, mask) = chain_log();
        assert_eq!(cascade_off(&log, &mask, &[2]), Mask::from_iter([1]));
        assert_eq!(cascade_off(&log, &mask, &[3]), Mask::from_iter([1, 2]));
        assert_eq!(cascade_off(&log, &mask, &[]), mask);
        assert_eq!(cascade_off(&log, &mask, &[1]), Mask::new());
        assert_eq!(cascade_off(&log, &mask, &[99]), mask);
    }

    #[test]
    fn cascade_off_repairs_an_invalid_mask() {
        let (log, mask) = chain_log();
        let mut broken = mask.clone();
        broken.remove(2);
        assert_eq!(cascade_off(&log, &broken, &[2]), Mask::from_iter([1]));
        // A middle op that is already OFF still drops its ON descendants.
        assert_eq!(cascade_off(&log, &broken, &[2]), Mask::from_iter([1]));

        let (log, mask) = dir_log();
        let mut other = mask.clone();
        for id in [1, 2, 3, 4] {
            other.remove(id);
        }
        other.insert(5);
        let cascaded = cascade_off(&log, &mask, &[1]);
        assert_eq!(cascaded, Mask::from_iter([2, 3, 4, 5]));
        assert_eq!(
            log.path_state(&cascaded).unwrap().path_of(50),
            Some(&p("other.txt"))
        );
    }
}
