# Sheaf: Persistent, Addressable, Overlay-View Versioning

> **Status:** design spec, draft 2. This describes a greenfield implementation. It shares no code with Sheaf v1 (Loro/inotify), and its stores are incompatible with v1 `.sheaf/` stores (see §11).
> **Markers:** **[verify]** marks an external fact not yet confirmed against a primary source. **[aspirational]** marks a moonshot target that gates nothing until it has been measured on CI hardware.

## 1. Vision & Domain Model

**Sheaf** is a persistent, non-linear undo and overlay-view versioning system for local development workspaces. Modern workflows have many actors (humans, AI coding agents, formatters, CLI tools, Git), and linear undo stacks or heavyweight `git worktree`s fit them poorly. Sheaf targets that gap.

Every tracked file is addressable and undoable **regardless of what tool edited it**, without unwinding unrelated subsequent edits.

### 1.1 Goals
* Non-linear (selective) undo of any Sheet, Chapter, or OpGroup without unwinding unrelated later edits, with explicit, structured hazard reports.
* Exact linear rewind to any historical state.
* Concurrent actors in one workspace without silent lost updates.
* No implicit destruction: every state Sheaf has observed remains recoverable until an explicit retention policy removes it.
* A defined degraded mode for every feature (§2.1). The moonshot tier is never the only tier.

### 1.2 Non-Goals
* **Multi-machine sync or collaborative editing.** Git is the sharing boundary. Consequence: IDs are store-local counters, and determinism is required only within one store.
* **Replacing Git,** tracking the Git index or staging area, or storing Git objects.
* **Semantic conflict detection** (AST- or type-aware). Hazards are textual (§3.6). Semantic safety comes from the verify hook (§3.6.3); semantic plug-ins are a Phase 4 moonshot.
* **Multi-user stores.** One OS user owns a store.
* **Runtime isolation for Views** (ports, databases, services).

### 1.3 Core Invariants
| # | Invariant |
| :--- | :--- |
| **I1 Projection** | At every **settlement point**, each tracked path that is not pending equals `project(view state)`. A settlement point is a completed reconciliation (§4.1; on Tier W, of a quiescent worktree), or a completed transaction with no open write handle on its paths. A path is *pending* while it has an uncaptured observation or an unsettled materialization. The only other exception is purged spans (§8.3). |
| **I2 No silent destruction** | Sheaf never destroys bytes it has not captured. Drift is reconciled by *capturing* it, never by overwriting it. Materialization displaces the old file by atomic exchange and inspects what it displaced (§3.9), so a save that lands between the check and the replacement is captured rather than lost. The precise per-platform guarantee is in §3.9. |
| **I3 Determinism** | Every projection is a pure function of an authoritative base snapshot and a committed WAL suffix. Tree checkpoints, caches, and indexes are derived state and must agree with that replay (or replay from genesis when no base snapshot exists). |
| **I4 WAL is truth** | The source of truth is the current store generation's `GENERATION`, `rules` (including redaction keys), `wal/` (segments, snapshots, `HIGHWATER`), and `blobs/`, plus undrained `ingress/` entries and unresolved staging artifacts (§3.9, §8.3). `.sheaf/CURRENT` names that generation. Indexes and caches are rebuildable; sole copies of observed user data are not. |
| **I5 Atomicity** | A transaction's logical effect (Sheets, DirOps, masks, PathMap) becomes visible all at once, at its durable `TxnCommit`. **Worktree settlement** is separate: while a transaction materializes, its paths are pending, and they settle when every step has reached its post-image or a durably recorded drift image. They never settle in a mix of the two images (§3.9). |

### 1.4 Core Vocabulary
| Term | Definition |
| :--- | :--- |
| **`Lsn`** | WAL log sequence number. Every durable record has one. |
| **`FileId`** | Store-local `u64` from a monotonic counter, decoupled from the filesystem path so renames never break history. |
| **`Sheet`** | Immutable record of one captured content change to a `FileId`. Its `SheetId` is the `Lsn` of the record that created it. |
| **`Mask`** | The set of active (`ON`) `SheetId`s for one `FileId` within one View. A file's contents are a **projection** of `(DAG, Mask)`. |
| **`PathMap`** | Per-View mapping between paths and `FileId`s. Its history is a set of toggleable `DirOp`s (§3.7). |
| **`Transaction`** | An atomic unit that changes masks and/or paths across files: capture batch, undo, redo, rewind, apply, compaction, re-genesis, purge, import. |
| **`OpGroup`** | The Sheets written by one bulk operation (`git checkout`, a formatter run), grouped for display and undo. |
| **`Chapter`** | A named boundary `(View, Lsn, ActorScope)`. It spans `[lsn, next chapter with an overlapping scope)`. No explicit `end`. |
| **`View`** | A named workspace lens: per-file Masks plus a PathMap. |
| **`Branch`** | A mutable name for a `(View, Lsn)`. Sheaf creates one automatically for every abandoned future. |
| **`Base`** | The Import transaction that created the initial Sheets, optionally anchored to a Git `HEAD`. |

---

## 2. System Architecture (3-Layer Stack)

```text
┌─────────────────────────────────────────────────────────────────────────┐
│ LAYER 3: Chapters, Branches, Views, Git State Machine, Grep, Agents     │
│  • `sheaf chapter / undo / redo / rewind / view / grep / compact`       │
│  • Copy-on-divergence Views • Git gitdir state machine • MCP + JSON CLI │
│  • Async line-delta trigram index (Roaring Bitmaps) for `sheaf grep`    │
└───────────────────────────────────┬─────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼─────────────────────────────────────┐
│ LAYER 2: Capture & Provenance (`sheaf-capture`)                         │
│  • `CaptureBackend` trait, capability-tiered (§2.1)                     │
│    - Tier W (default): inotify / FSEvents / ReadDirectoryChangesW       │
│    - Tier F (opt-in, gated): FUSE in-place mount                        │
│  • Path classification: tracked / volatile (recovery ring) / hard-ignore│
│  • Save-pattern catalog, identity rules, OpGroups, session attribution  │
└───────────────────────────────────┬─────────────────────────────────────┘
                                    │
┌───────────────────────────────────▼─────────────────────────────────────┐
│ LAYER 1: Core Data Model, Undo Algebra & Store (`sheaf-core`)           │
│  • WAL (source of truth) + transactions + crash recovery                │
│  • Append-only positional Sheet DAG, Eg-walker/Fugue replay             │
│  • Transition hazard detector (orphan, collision, concurrent overlap)   │
│  • PathMap DirOps • compaction • re-genesis retention • purge           │
└─────────────────────────────────────────────────────────────────────────┘
```

### 2.1 Capability Tiers

Every user-visible feature documents its Tier W behavior. Tier W is the dogfood target and the permanent fallback. Tier F becomes a default only where it meets the §10.3 budgets.

| Capability | Tier W (watcher) | Tier F (FUSE) |
| :--- | :--- | :--- |
| Save boundary | `IN_CLOSE_WRITE` / `IN_MOVED_TO` (or the platform equivalent) plus `capture.settle_ms` | Release of the last write-capable handle on the inode (§4.4) |
| Captured bytes | Read after the event, so they may include a later write (two saves can merge into one Sheet) | Exact |
| Actor attribution | Integrations and `SHEAF_ACTOR` only; otherwise `unknown` | Caller PID resolved to a session (§4.6) |
| Stale-write detection | Integrations only | `last_read_mask` |
| Rename / temp-swap identity | Cookie-matched move pairs plus heuristics | Exact |
| Editor reload after undo | fsnotify events from writes through the visible path | Same, plus inode/entry invalidation |
| Views | Reflink or copy materialization | Virtual mount, copy-on-divergence |
| Overhead on ignored paths | None (no watches) | Lookup/getattr round trips; read/write passthrough where available |

---

## 3. Layer 1: Core Data Model & Algorithms (`sheaf-core`)

### 3.1 Core Rust Types

```rust
pub type Lsn       = u64;
pub type FileId    = u64; // store-local monotonic counter
pub type SheetId   = Lsn; // commit-ordered and globally unique within the store
pub type DirOpId   = Lsn;
pub type OpGroupId = Lsn;
pub type ChapterId = u64;
pub type ViewId    = u32;
pub type ActorId   = u32; // interned descriptor, e.g. "human/vscode", "agent/claude", "git"

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Mask(pub roaring::RoaringTreemap);

#[derive(Clone, Debug)]
pub struct Sheet {
    pub id: SheetId,
    pub file_id: FileId,
    /// The exact set of sheets whose projection `payload` was diffed against (the "prepare version").
    /// It is NOT necessarily causally closed: after S2 is undone, a new sheet may contain
    /// S3 (a child of S2) but not S2 itself.
    pub parents: Mask,
    pub actor: ActorId,
    pub op_group: Option<OpGroupId>,
    /// `CONFLICT` marks a conflict Sheet (§3.6.2); `STALE_WRITE` a writer-wins stale write (§4.6).
    pub flags: SheetFlags,
    /// For writer-wins recovery: the recorded read-base mask, if known; None means unknown provenance.
    pub stale_base: Option<Mask>,
    /// Informational only. Never used for ordering or LWW.
    pub timestamp_ns: u64,
    pub payload: SheetPayload,
}

#[derive(Clone, Debug)]
pub enum SheetPayload {
    /// Positional edits on the UTF-8 projection of `parents`. Offsets lie on char boundaries.
    TextOps(Vec<PosOp>),
    /// Whole-content replacement: import, kind switch, size threshold, or `lww`-classified files.
    Whole { blob: [u8; 32], size: u64, kind: ContentKind },
    /// Mode / exec-bit change.
    Meta { mode: u32 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContentKind {
    Text,    // enters the Fugue tree; selective undo
    TextLww, // `lww`-classified or oversize text; whole-blob LWW, never enters the Fugue tree
    Binary,
    Symlink, // blob = link target bytes
}

#[derive(Clone, Debug)]
pub enum PosOp {
    Insert { byte_pos: usize, bytes: Vec<u8> },
    Delete { byte_pos: usize, byte_len: usize },
}
```

**Existence lives in the PathMap.** Create, delete, and rename are `DirOp`s (§3.7), not payload variants.

**`parents` on disk:** stored as a delta against the previous Sheet of the same file in `SheetId` order: `{ add: [SheetId], remove: [SheetId] }`. A sequential edit encodes as `add = [prev]`. That is O(1) per Sheet; storing the full mask on every Sheet would cost O(history). Materialized masks are cached in memory.

**Topological order is free:** a Sheet's parents are always committed before the Sheet, so `SheetId` order is a valid topological order.

**Effective content for a mask `M`:**
* *Kind:* the kind set by the highest-`SheetId` kind-defining Sheet in `M`. `Whole` sets its own kind; `TextOps` implies `Text`. LWW is by `SheetId`, never by wall clock.
* *`TextLww` / `Binary` / `Symlink` content:* that `Whole` Sheet's blob. Resolution is O(1) and never touches the Fugue tree, so a 500 KB `Cargo.lock` saved 100 times accumulates no dead spans.
* *`Text` content:* the Fugue projection (§3.4–3.5). Only `Whole{Text}` enters the tree: at import, and when a file switches back to `Text` after a non-text period. It replays as "delete every visible byte, then insert the content".
* *Mode:* the highest-`SheetId` `Meta` in `M`, otherwise the mode at creation.

### 3.2 File Classification (at capture)

Rules apply in order; the first match wins:
1. **Path class** (§4.3): hard-ignored or volatile paths get no Sheets.
2. **Explicit patterns** (`[classify]` in config or `.sheafattributes`):
   * `lww`: stored as `Whole{TextLww}` and excluded from selective undo and hazard analysis. Default list: `Cargo.lock`, `package-lock.json`, `pnpm-lock.yaml`, `yarn.lock`, `go.sum`, `*.min.js`, `*.map`. Reclassifying a file from `lww` to `text` emits one `Whole{Text}` to seed its Fugue tree.
   * `binary` and `text` force the kind.
3. **Size:** text files larger than `capture.max_text_bytes` (default 2 MiB) are stored as `Whole{TextLww}`.
4. **Content:** valid UTF-8 with no NUL bytes is `Text`; anything else is `Binary`. Non-UTF-8 text encodings (Latin-1, UTF-16) are stored as `Binary`, which keeps full history but gives no selective undo.
5. **Symlinks** are stored as `Whole{Symlink}`. Submodule gitlinks and nested repositories are not tracked.

**Line endings:** bytes are stored verbatim. The line diff treats `\n` as the terminator, so a CRLF `\r` stays inside its line.

### 3.3 Algorithm A: Two-Pass Diff Bridge (Bytes $\rightarrow$ `Vec<PosOp>`)

Pure character-level diffs produce fragmented edits across unrelated lines, and those fragments create false-positive CRDT anchor dependencies. Sheaf uses a **two-pass diff**:

1. **No-op check:** if `old_bytes == new_bytes`, emit nothing. A duplicate `Cmd+S` creates zero Sheets.
2. **Classification:** apply §3.2. A non-text result emits `Whole`.
3. **Pass 1 (line-level Histogram diff):** run Histogram diff (via `imara-diff`) on `old_str` vs `new_str` to isolate contiguous changed line blocks.
4. **Pass 2 (intra-line refinement):**
   * A pure line insertion or pure line deletion is emitted directly as a single `PosOp::Insert` or `PosOp::Delete`.
   * A hunk that replaces $1$ line with $1$ line (or a small, highly similar block) gets a token/word-boundary diff inside the line. Small edits such as changing a variable value stay localized and never cross UTF-8 char boundaries.
5. **Sequential normalization:** emit `PosOp`s in forward cursor order, adjusting `byte_pos` for ops already emitted in the same `Vec<PosOp>`.

**Required property:** `apply(diff(a, b), a) == b` for all inputs, fuzzed with multi-byte UTF-8 and CRLF (§10.1 #9).

---

### 3.4 Algorithm B: Eg-walker Replay into a Fugue Tree

At rest, Sheaf stores only compact positional Sheets. To project a mask, it replays them into an in-memory tree.

**Known set:** for a Sheet $S$,
$$\text{Known}(S) = S.\text{parents} \cup \text{Ancestors}^*(S.\text{parents})$$
This is every sheet in $S$'s author's history, *including* sheets that were undone when $S$ was written. Nodes from any other sheet (concurrent edits, other Views) are **unknown** to $S$ and must never influence where $S$'s inserts are placed. This matches the Eg-walker prepare version, where items not yet inserted in the event's causal past are skipped.

**Node states while replaying $S$:**
* *Unknown:* origin $\notin \text{Known}(S)$.
* *Visible:* origin $\in S.\text{parents}$ and $\text{deleters} \cap S.\text{parents} = \emptyset$.
* *Hidden:* known but not visible (its origin was undone, or a parent deleted it).

**Replay set:** to project masks $M_1 \dots M_k$, replay $G = \bigcup M_i \cup \text{Ancestors}^*(\bigcup M_i)$ in `SheetId` order. This set is causally closed.

**Restriction consistency:** placement depends only on known nodes. A node's Fugue parent is therefore always in its own Known set, and the nodes outside any causally closed $G$ form whole subtrees. Removing those subtrees leaves the in-order traversal of $G$'s nodes unchanged, and lazy splits preserve order. As a result:
* subgraph replay, checkpoint + tail replay, and a hot tree that also contains unrelated sheets all project identically (I3, §10.1 #8)
* **View independence:** sheets written in one View never change the order of another View's projection

**Cost model:**
* *Hot files:* the tree is kept in memory and extended incrementally. Any undo costs one traversal.
* *Cold files:* load the latest checkpoint, then replay at most `checkpoint_interval` Sheets.
* *Growth:* the tree grows with total inserted bytes over history, because deleted spans are retained. Only re-genesis (§3.8.3) shrinks it.

#### Data Structures
Two structures index the same span nodes:
* **Fugue tree** (parent / left children / right children). It decides document order only, and is consulted only when placing an insert.
* **Content tree:** a B-tree of spans in document order, in the style of Eg-walker. Each span carries `origin_sheet`, `deleters`, its byte range, and per-subtree aggregates of visible length and known count. That gives $O(\log N)$ offset lookup and $O(\log N)$ "next known node". The aggregates are updated as the prepare version moves (Eg-walker retreat/advance).

```rust
pub type NodeId = u32;

/// Single ordering key used for ALL sibling ordering.
/// Lazily split nodes inherit the key and advance `byte_offset`.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct NodeKey { pub origin_sheet: SheetId, pub op_index: u32, pub byte_offset: u32 }

pub struct FugueNode {
    pub id: NodeId,
    pub key: NodeKey,
    /// Multi-deleter set (NOT a boolean tombstone), so a deletion can be undone (resurrection).
    pub deleters: SmallVec<[SheetId; 2]>,
    /// Slice into the replay text arena.
    pub bytes: Range<usize>,
    pub parent: Option<NodeId>,
    pub left_children: SmallVec<[NodeId; 2]>,  // sorted by NodeKey
    pub right_children: SmallVec<[NodeId; 2]>, // sorted by NodeKey
    /// Visible neighbours at insertion time. Used for hazard detection, independent of placement.
    pub left_anchor: Option<NodeId>,
    pub right_anchor: Option<NodeId>,
    /// Transient: state under the prepare version of the sheet currently being replayed.
    pub prepare_state: PrepareState, // Unknown | Visible | Hidden
}
```

#### Replay Step for Sheet $S$
1. **Sync `prepare_state` to $S$:** recompute the state of every node whose origin or deleters intersect `prev_known Δ Known(S)` or `prev_parents Δ S.parents`. Between consecutive sequential sheets that difference is usually `{prev}`. Content-tree aggregates are updated along the way.
2. **Replay each `PosOp`:**
   * **`Insert { byte_pos, bytes }`:**
     1. Locate `byte_pos` in the visible sequence through the content tree. If it lands strictly inside node $n$, split $n$ lazily into $n_L$ and $n_R$: $n_R$ inherits $n$'s right children and becomes the first right child of $n_L$, and both halves keep `deleters`.
     2. `left_origin` = the visible node immediately before `byte_pos`, or `ROOT`.
     3. **Placement** (Fugue tree rule, evaluated over **known nodes only**; unknown nodes are skipped as if absent):
        * If `left_origin` has no *known* right children, attach the new node as a right child of `left_origin`.
        * Otherwise, attach it as a left child of `right_origin`, which is the next *known* node (visible or hidden) after `left_origin` in in-order traversal.
        * This is equivalent to draft 1's test ("is `right_origin` a descendant of `left_origin`?") provided `right_origin` is the next **known** node. Draft 1 took the next *visible* node, which misplaces inserts next to hidden known spans. Draft 2 took the next node of the full tree, which lets unknown concurrent nodes capture inserts.
        * *Example:* $S_0$ writes `AB`; $S_1$ (`X`) and $S_2$ (`Y`) both have `parents = {S_0}` and insert between `A` and `B`. Each sees only `A` and `B`, so `X` and `Y` become sibling left children of `B`, ordered by `NodeKey`.
        * Sibling order for right children (Fugue vs FugueMax) is **[verify]** against Weidner & Kleppmann, *The Art of the Fugue*. §10.1 #10 pins it with a differential test.
     4. Set `left_anchor = left_origin`, `right_anchor` = the visible node immediately after, and `prepare_state = Visible`.
   * **`Delete { byte_pos, byte_len }`:** walk the visible nodes covering the range, splitting at the ends. Push `S.id` onto each node's `deleters` and set `prepare_state = Hidden`.

**Checkpoints:** every `checkpoint_interval` Sheets of a file (default `256`), persist the tree containing all of that file's Sheets up to that Lsn, as derived state. By restriction consistency, a checkpoint can serve any replay set. Cold replay is then at most 256 Sheets, which makes cold-start cost independent of file age. The tree's *size* still grows with history (see above).

---

### 3.5 Algorithm C: The Visibility Equation (Projection)

Once the tree covers the mask's replay set, the materialized bytes for **any** mask $M$ come from a single in-order traversal:

$$\text{visible}(n, M) \iff \big(n.\text{origin\_sheet} \in M\big) \;\land\; \big(n.\text{deleters} \cap M = \emptyset\big)$$

Concatenate `arena[n.bytes]` for every node where `visible(n, M)` holds.

* **Undo of insert:** removing $S$ from $M$ makes `origin_sheet ∈ M` false, which hides $S$'s inserted spans.
* **Undo of delete (resurrection):** removing $S$ from $M$ makes `deleters ∩ M == ∅` true, which resurrects the deleted spans at their original Fugue coordinates with their identities intact.
* **Post-undo edit + redo:** if $S_4$ was written with `parents = M \ {S_2}`, redoing $S_2$ projects $M \cup \{S_2, S_4\}$. Because `parents` need not be causally closed, the resulting order of $S_4$ relative to $S_2$ is **deterministic but not intent-preserving**. Sheaf does not claim this case is safe: the transition detector reports it as `ConcurrentOverlap` whenever the two touch the same gap (§3.6).

---

### 3.6 Algorithm D: Transition Hazard Detection & Policy

Detection runs on **every** mask transition $O \rightarrow N$ per file: undo, redo, rewind, apply, stale-write merge, and compaction checks. Define $\Delta_{off} = O \setminus N$ and $\Delta_{on} = N \setminus O$; either may be empty, and mixed transitions are allowed.

**Exact-state shortcut:** if $N$ equals a mask that was the live mask of this file at some logged Lsn, the transition is hazard-free, because that state really existed. A per-file hash index of historical masks makes this check cheap. Rewind and "redo immediately after undo" always take this path.

#### 3.6.1 Definitions and Hazards
Definitions are **per byte** of the tree (every byte ever inserted, visible or not). Implementations may work on spans, but must produce exactly the hazards these byte-level definitions produce (§10.1 #1).

* **Visibility:** $\text{vis}(x, M) \iff x.\text{origin} \in M \land x.\text{deleters} \cap M = \emptyset$.
* **Saw:** $\text{saw}(b, a) \iff a \in b.\text{parents}$, meaning $a$'s effects were visible when $b$ was written. Hazards use this relation, not `parents*` ancestry. Ancestry goes through undone sheets: if S2 has a surviving child, S2 is an *ancestor* of a sheet written after S2 was undone, yet that sheet never saw S2's text.
* **Insert run:** the bytes inserted by one `PosOp::Insert`. A run's anchors are fixed at write time and shared by all of its bytes, including after lazy splits: $L$ is the byte visible immediately before the insertion point (or `ROOT`), and $R$ is the byte visible immediately after (or `END`). "$L$ ends with `\n`" means $L$'s byte is `\n`; "the run ends with `\n`" means its last byte is `\n`.
* **Byte states:**
  * `Resurrected` = $\neg\text{vis}(O) \land \text{vis}(N)$ with origin in $O \cap N$
  * `Appeared` = $\text{vis}(N)$ with origin in $\Delta_{on}$
  * `Hidden` = $\text{vis}(O) \land \neg\text{vis}(N)$
  * `Surviving` = visible in both
* **Stable core** $C = \{ s \in O \cap N : \text{saw}(d, s)\ \forall d \in \Delta_{off} \cup \Delta_{on} \}$.
* **Stable byte:** a `Surviving` byte whose origin is in $C$.
* **Gaps:** maximal runs of non-stable bytes (invisible ones included) between consecutive stable bytes, in tree order, bounded by `ROOT` and `END`. With `cross_line_boundary_safe = true`, a gap also ends after every `\n` byte that is visible in both $O$ and $N$; that `\n` belongs to the gap it ends.
* **Lines:** a byte's line is $1 +$ the number of `\n` bytes visible in $N$ that precede it in tree order. This also holds for invisible bytes, which get the line where they would appear. A hazard's `lines` is the min..max line over its involved bytes. When several occurrences share a hazard key, there is one hazard with the union span.

Hazards:
1. **`OrphanedEdit`** (from $\Delta_{off}$). Considered for every insert run with at least one `Surviving` byte. Let $A$ be the run's sheet, `left_in` = $L.\text{origin} \in \Delta_{off}$, and `right_in` = $R.\text{origin} \in \Delta_{off}$. It fires when:
   * **Interior orphan:** `left_in ∧ right_in` (`undone` = $L$'s origin), **or**
   * **Same-line edge orphan:** `left_in` and $L$ is not `\n` (`undone` = $L$'s origin), **or** `right_in` and the run does not end with `\n` (`undone` = $R$'s origin).

   Interior takes precedence over SameLineEdge for the same run and `undone`. The key is `(sheet A, undone, kind)`, and the involved bytes are the run's `Surviving` bytes. Cross-line inserts that are separated by `\n` do not fire.
2. **`ResurrectionCollision`** (from $\Delta_{off}$): within one gap, a `Resurrected` byte $r$ with some $u \in r.\text{deleters} \cap \Delta_{off}$, together with a `Surviving` byte $a$ where $\text{saw}(a.\text{origin}, u)$. Key: `(u, a.origin)`. Involved bytes: $r$ and $a$.
3. **`ConcurrentOverlap`** (from $\Delta_{on}$, merges, stale writes). The **contributors** of a gap are:
   * the origin of every byte in it that is visible in $N$ and whose origin is not in $C$
   * every $d \in x.\text{deleters} \cap N$, $d \notin C$, for each byte $x$ in the gap whose origin is in $N$ (an effective deletion)

   It fires for each contributor pair $a < b$ where at least one is in $\Delta_{on}$ and $\neg\text{saw}(a, b) \land \neg\text{saw}(b, a)$. Key: `(a, b)`. Involved bytes: the gap bytes that $a$ or $b$ contributed.
   * *Redo example:* S2 changes `100`→`500`, S2 is undone, S4 changes `100`→`200`, then S2 is redone. S2 and S4 are concurrent and share a gap, so this fires; without it, the result would silently be `500200`.
   * *Merge example:* `x = 1` becomes `x = 2` on one side and `x = 3` on the other. This fires instead of silently producing `x = 23`.
4. **`PathCollision`** (PathMap): the transition would give one path two live FileIds, or would move a file onto an occupied path, including one occupied by a volatile file (§3.7).
5. **`PathDependency`** (PathMap): turning OFF a DirOp that still has an ON descendant for the same FileId, turning ON a DirOp whose parent is OFF, or leaving two ON heads for one FileId (§3.7).

**Scope of the guarantee:** these hazards are *textual*. A new function below an undone function that calls it does not fire, and neither do cross-file dependencies. §10.2 measures the detector's precision and recall, and the verify hook covers semantic safety.

#### 3.6.2 Policies (`[conflict]`)
```rust
pub enum ConflictPolicy {
    /// Abort the whole transaction (all files). Return a structured `Vec<Hazard>`
    /// with paths, line ranges, SheetIds, and actors.
    Strict,
    /// Commit, plus a conflict Sheet that writes markers (see below). Path hazards fall back to Strict.
    ConflictMarkers,
    /// Add dependent sheets to the transition, report the closure, refuse above `cascade_limit` without --force.
    Cascade,
}
```
`Strict` is the **provisional** default. The final default is chosen from the Phase 1 hazard-rate study (§9, §10.2): if format-on-save makes `Strict` abort most undos, the default changes.

**ConflictMarkers via a conflict Sheet** (the Git/jj model, with no dual truth):
* The transaction commits $N$ and then a **conflict Sheet** $C$: `actor = sheaf`, `flags = CONFLICT`, `parents = N`. Its payload lays out each hazard region as diff3-style markers. For `ConcurrentOverlap` it may delete the interleaved text and re-insert each side separately.
* On disk the file is `project(N ∪ {C})`, so I1 holds with no exception.
* Partial resolutions are ordinary saves, diffed against disk like any other capture.
* A conflict is **open** while any marker node originating from $C$ is visible in the live mask. Detection is exact and needs no text scanning. `status` lists open conflicts with line numbers.
* Undoing $C$ returns the file to `project(N)`. `grep` excludes conflict-Sheet nodes unless `--include-conflicts` is given.

#### 3.6.3 Verify Hook (`[verify]`)
The verify hook runs `verify.command` (e.g. `cargo check --workspace`) within `timeout_s`. A run is attributed to a **generation**: the View's masks and PathMap, plus a **view-wide capture sequence number** that every capture bumps.
* **Advisory by default:** a command may read any file, including ignored and external inputs, and a transient change can come and go between captures. So on a mutable worktree no reconciliation can certify what the command saw. A result counts as *current* when the capture sequence number is unchanged and the worktree reconciles clean across the run. Even then it is **advisory**, and on Tier W it is only ever reported.
* **Revert eligibility:** `on_fail = "revert"` applies only to verification against **frozen inputs**: a scratch View (Phase 3) or another declared, snapshot-backed input set. The target's affected masks, paths, and images must also still equal the checked post-state. If the revert's materialization meets drift after its intent (§3.9 step 3), those paths are captured and reported, and the revert completes partially and says so. Before Phase 3, `revert` is rejected at config load for Tier W. `"report"` only reports.
* **Scratch Views (Phase 3):** pre-publication verification runs in a scratch View against its frozen inputs. Publication revalidates the target View's generation, and a failed check discards the candidate. Agents should always configure the hook.

---

### 3.7 PathMap, Existence & Identity

Each View maps `FileId → Option<PathEntry { path, kind: File | Dir }>`.
* **DirOps:** changes are `DirOp`s inside transactions: `Link { file, path }`, `Unlink { file }`, `Move { file, from, to }`. Each DirOp records `parent: Option<DirOpId>`, the ON DirOp that defined the file's path state when it was applied, so each FileId has a causal chain. Each View has a **dir mask** of ON DirOps.
* **Path state:** a file's path is given by the head of its ON chain. The ON DirOps of a FileId must form one unbroken chain from its root `Link`; anything else raises `PathDependency` (§3.6.1). For example, with `Link(a.rs) → Move(a→b) → Move(b→c)`, undoing the middle Move fires a hazard instead of silently doing nothing. `Cascade` turns the dependent `Move(b→c)` off as well, which yields `a.rs`. Undo, redo, and rewind of create, delete, and rename work by toggling DirOps within that rule.
* **Invariant:** at most one live FileId per path. A transition that would break it raises `PathCollision`.
* **Directory rename:** one transaction containing a `Move` for every descendant FileId.
* **Empty directories:** tracked as `Dir` entries so a rewind recreates them. Git-ignored directories are excluded.
* **Path keys:** normalized according to filesystem capabilities probed at `init` (case sensitivity, Unicode normalization). On case-insensitive filesystems, a case-only rename is a `Move`.

**Identity rules** when a path appears (first match wins):
1. **Tracked-destination overwrite:** renaming a file or symlink onto a tracked file or symlink preserves the **destination** FileId, before considering any rename cookie. A temp source never gets a FileId. For a long-lived tracked source, one transaction creates the destination's content/kind/mode Sheets and unlinks the source FileId; its old content remains in history. It never emits a source `Move` onto the occupied destination. This transaction is the default undo/redo unit (§4.5 #8).
2. **Rename pair to an unoccupied destination:** an exact rename (Tier F) or a cookie-matched `IN_MOVED_FROM`/`IN_MOVED_TO` pair (Tier W) keeps the source FileId. Directory renames follow the descendant-transaction rule above and validate occupancy; the file-overwrite rule does not authorize deleting subtrees.
3. **Path reuse:** an unlink and create of the same path within `identity.reuse_window_ms` (default 2000), or within the same OpGroup, keeps the FileId. This covers `git checkout`, delete-and-create generators, and backup-by-rename saves.
4. **Otherwise** the file gets a new FileId. Content-similarity move detection happens only at `log --follow` time and never rewrites identity after the fact.

---

### 3.8 Algorithm E: Storage, Compaction & Retention

Storage is described in §6. Per-file Sheet logs are compacted extracts of the WAL.

#### 3.8.1 Compaction (squash) — CLI `sheaf compact`
**Input:** a set $R$ of Sheets of one file.

**Preconditions** (all required):
* **(a) Convex:** no Sheet outside $R$ is both a descendant of one member of $R$ and an ancestor of another.
* **(b) Single entry:** every member's `parents`, restricted to non-$R$ Sheets, is the same set $P$.
* **(c) All-or-none:** every retained mask (§3.8.3), and the `parents` of **every stored Sheet of the file outside $R$** (retained or not), contains all of $R$ or none of it. Members' own `parents` are exempt, since a sequential run's later members always contain the earlier ones.
* **(d) No concurrency exposure:** let a sheet *know* $R$ if any member of $R$ is in its `Known` set (§3.4). No retained mask and no stored `parents` may contain a Sheet concurrent with $R$ together with any member of $R$ **or any Sheet that knows $R$**. A prepare mask that mixes a concurrent Sheet with $R$'s descendants, even with every member of $R$ OFF, positions its Sheet's ops against an interleaving that compaction changes. *Counterexample (review R1-2):* S1 `A`; R = {S2 inserts `t`, S3 deletes it}; S4 (parents {1,2,3}) inserts `q`; S5 (parents {1}) inserts `y`; S6 (parents {1,4}) inserts `x`; S7 (parents {1,4,5,6}) deletes `x`. Without this rule, the retained mask {1,2,3,4,6,7} changes from `qA` to `qAx`. This is also what keeps kind/mode LWW resolution unchanged. **Scope:** compaction preserves the projection of every mask that contains all of $R$ or none of it and no Sheet concurrent with $R$. A *future* mask that combines $S^*$ with a currently unretained concurrent Sheet (for example, a later redo or `view apply` of an abandoned branch) may interleave differently than it would have with $R$. Merge order between concurrent edits is deterministic, but it depends on the compacted history.
* **Identity validation (defense in depth):** after planning, and before any record is written, the planner checks every retained mask and the `parents` of every stored Sheet that knows $R$. In each, the **identity sequence** (each visible byte with its `NodeKey`, $R$'s keys mapped to `S*`'s) must equal the pre-compaction one. A mismatch refuses the compaction. Equal strings are not enough, since identical bytes can trade places. Compaction is a rare background operation, so this cost is acceptable.
* **(e) Chapter boundaries:** no Chapter boundary falls strictly inside $R$'s Lsn span unless `--merge-chapters` is given.
* **(f)** *(removed)*. Draft 3 refused when a retained mask held two mutually concurrent descendants of $R$, on the theory that removing $R$'s born-and-died hidden nodes could flip their merge order. That can't happen when these three hold: Pure Fugue (one `NodeKey` comparator for both child lists), the origin- and position-preserving payload below, and (h). Downstream inserts are confined to gaps between visible nodes, and each gap's insertion slots are isomorphic before and after compaction. 20,007 targeted and random cases where (f) was the only refusal all preserved every in-scope projection (§10.1 #6). The letter is kept so later preconditions keep their names.
* **(g) Content kind:** $R$ contains only `TextOps` Sheets. Ranges are split at `Meta` and `Whole` Sheets. Runs of `Whole` Sheets on `TextLww`/`Binary`/`Symlink` files compact by keeping only the highest member, subject to (c)–(e).
* **(h) Contiguous:** no Sheet of the same file outside $R$ has an id strictly between `min(R)` and `max(R)`. `S*` re-keys $R$'s surviving bytes from their members' ids to `max(R)`. Fugue orders siblings by `NodeKey`, so an interleaved foreign id, such as a concurrent Sheet in another View, would swap sibling order with $R$'s bytes. That reorders projections even of masks that contain none of $R$. Found by the strengthened §10.1 #6 test.

**Payload emission order:** `S*` emits every surviving $R$ insert first, at its exact position in $T$ while every $P$-visible byte is still present, and only then deletes the $P$ bytes that $R$ hides. Deleting first would re-anchor an insert that followed a deleted $P$ span in front of it.

**Result:**
* `S* = Sheet { id: max(R), parents: P, payload: squash(P, R) }`. The payload is **origin-preserving**: it inserts exactly the bytes that $R$ makes visible in `project(P ∪ R)`, and deletes exactly the $P$ bytes that $R$ hides. A plain `two_pass_diff(project(P), project(P ∪ R))` is not enough: it may delete and re-insert equal bytes that originate in $P$, and then a retained mask that later toggles a $P$ sheet off projects differently. By (b) and (c), no Sheet with an id between `min(R)` and `max(R)` is related to $R$, so `max(R)` keeps `SheetId` order topological. It also sorts `S*` where $R$'s last write was.
* Downstream payloads stay **bit-identical**, because each one is positional relative to its own `parents`' projection, and that projection is unchanged for every mask containing $R$.
* Compaction rewrites the file's replay history. It commits as a WAL `Compact { file, members: R, result: S* }` record, and the derived logs, checkpoints, and index are rewritten from it.
* An **alias table** `R → S*` resolves references in older WAL records, Chapters, and grep postings.
* Original Sheet bytes are kept until GC, so compaction is reversible until then.

#### 3.8.2 Automatic Compaction
`retention.compact_within_chapters_older_than_days` compacts Sheets *inside* each Chapter span only, never across one. This is the replacement for draft 1's `auto_squash_before_commits`, which contradicted `preserve_chapter_boundaries` because Git commits create Chapters.

#### 3.8.3 Retention via Re-Genesis
* **Protected state masks:** the live masks of every View, Branch masks, masks at pinned Chapters, and masks at Chapters newer than `retention.horizon_days`. **Prepare masks** are the `parents` of Sheets that survive re-genesis. The two play different roles and must not be pooled. Pooling them would empty $H$, because the oldest protected Sheet's `parents` shares nothing with the protected masks.
* **Horizon set $H$ per file:** the maximal set of Sheets that
  1. are older than the horizon
  2. are contained in every protected state mask
  3. are contained in the prepare mask of every surviving Sheet `s ∉ H` (i.e. `s.parents ⊇ H`)

  It is computed greedily in `SheetId` order. A Sheet that is in no protected mask and in no surviving prepare mask is *dropped*. Ordinary sequential history therefore yields a non-empty $H$; a regression test pins this.
* **Refusals:** re-genesis refuses when
  * H's effective kind is not `Text` but H's text projection is non-empty: latent text that a retained mask could resurrect would have no nodes left (review R1-4)
  * a surviving stored Sheet's `parents` contains a dropped Sheet, or only part of $H$
* **Re-genesis:**
  * replace $H$ with one `Whole{project(H)}` Sheet with id `max(H)`, and record H's effective mode (its highest `Meta`, else the previous base mode) as the file's **base mode**: `resolve` uses the highest `Meta` in a mask, else the base mode, so no retained mask changes mode
  * rewrite retained masks and `parents` from $H$ to `{max(H)}`
  * drop every Sheet with id `< max(H)` that is outside $H$ and in no protected mask or surviving prepare mask (undone Sheets nothing references). Unreferenced Sheets *above* `max(H)` are untouched by re-genesis.
  * rebuild the file's tree
  * re-genesis removes hidden nodes just as compaction does; the same argument applies (20,004 cases, §10.1 #12), so no concurrent-descendant guard is needed
* **Loss is explicit:** `sheaf gc --dry-run` lists every redo it would make impossible, and every pin that blocks retention.
* **GC removes:** blobs unreachable from retained Sheets, WAL segments fully covered by a store snapshot (§3.8.4), superseded checkpoints, and pre-compaction originals.

#### 3.8.4 History Generations & Expired References
Compaction and re-genesis rewrite history, so references into the rewritten region are versioned.
* **Generations:** each file has a **history generation**, a counter bumped by every `Compact`/`Regenesis` record of that file.
* **Historical references:** a historical mask (§5.1 mask history) or a timeline reference (`@~N`, an Lsn, a SheetId) **survives** a rewrite only if it was *validated across it*:
  * its identity sequence, resolved kind, and mode after the rewrite equal the originals (§3.8.1 identity validation runs over every historical mask within retention)
  * identities are compared through a **per-byte key map** from each surviving old `(SheetId, op_index, byte_offset)` to the key `S*` emitted for that byte. A SheetId alias is not enough.
* **Expired references:** every other historical mask, including those containing only part of $R$ and those naming a dropped Sheet, is **expired**:
  * resolving it returns `ExpiredReference { file, lsn, generation }`, and it is never silently aliased
  * it is removed from the exact-state index (§3.6), so only validated states count as evidence that a state existed
  * rewinding to it is refused
* **Store snapshots** (prerequisite for deleting WAL segments): a checksummed snapshot `wal/snapshot-<lsn>.bin` holds the full Timeline state at its covered Lsn (DAGs or their checkpoints, masks, mask history within retention, PathMap, chapters, generations, required blob hashes, outstanding observations, repair uncertainty ranges, and committed ingress consumption receipts whose entry removal is not yet directory-fsynced). Generation switches carry these receipts too; GC never retires their last copy before durable entry removal (§8.3).
  * *Quiescent cut:* a GC snapshot is taken only at a cut with no pending intent, so it never cuts through a provisional capture or consumption.
  * *Recovery snapshot:* only repair (§6.1) may snapshot a non-quiescent cut. It then carries each pending intent's complete recovery state: plan, provisional Sheets and DirOps, `Drift` records, and provisional `Consume` records.
  * *Writing:* to a temp file, then fsync, rename, and fsync the directory. Only then may segments wholly below its Lsn be deleted.
  * *Replay:* recovery starts from the newest valid snapshot plus the WAL suffix. After the generation's base snapshot, the first suffix record must be `suffix_start_lsn` (§6.1). After any later snapshot, ordinary continuity applies: the next record is `lsn + 1`.
  * *Source of truth:* snapshots live under `wal/` because they are part of it (I4).

---

### 3.9 Transactions & Crash Recovery

Every mutation is a transaction: capture batch, undo, redo, rewind, apply, compact, re-genesis, purge, import.

**Protocol:**
1. **Plan:** compute target masks and DirOps for every affected file, then run §3.6 on all of them. Under `Strict`, any hazard aborts the whole transaction before anything is written, and the report covers every file. A ten-file refactor therefore never undoes seven files and then stops.
   * **Worktree plan:** derived from transaction-wide **initial and final images keyed by normalized path**, not per file. Each path gets one logical step, `initial → final`, so a swap of `a` and `b` is two in-place replacements, not removals followed by writes into "freed" paths.
   * **Typed images:** an *image* is `Absent`, `File { content_hash, executable }`, `Symlink { target }`, or `Dir`. Images compare as typed values. A regular file and a symlink with the same payload differ, and so do two files with the same bytes but different executable bits. Every image comparison in this section compares typed images. Directory equality additionally checks the expected occupancy/tree manifest; two `Dir` tags alone never establish equality or authorize cleanup.
   * **Spellings:** the PathMap stores each entry's normalized key and its actual spelling separately. A case-only rename on a case-insensitive filesystem is therefore a step even though the key and bytes are unchanged.
   * **Ordering:** steps follow filesystem dependencies (parents before children for creations, children before parents for removals). Directory occupancy is validated against the transaction-wide initial tree and the planned child removals. Untracked children are never expendable, so a directory that is to become a file but still holds untracked entries refuses the plan.
   * **Compound steps:** a step that needs more than one syscall (directory ↔ file) is executed as a sequence of journaled sub-steps, each an atomic rename to or from a deterministic displaced name (see step 3). Recovery accepts each intermediate state.
   * **Final-tree check:** `PathCollision` already includes the file-versus-descendant rule (a live File may not be an ancestor of another live path), so a valid final PathMap is always a valid filesystem tree.
   * **Captures** record bytes the tool already wrote, so they emit no steps. The exception is a capture whose resolved post-image differs from the observed save: a stale-write merge (§4.6) or a conflict overlay. It emits a step, but only after the save is recoverable, because its Sheet (`project(last_read ∪ S_new)` reproduces the save) is in the same intent batch.
2. **Preflight and intent:**
   * **Preflight:** checks every path's initial image against the worktree, once, before the intent. A mismatch returns drift to the planner; nothing is written, and the planner captures the drift and re-plans.
   * **Blobs:** every blob the plan or its records reference is made durable first.
   * **Staging reservation:** for each filesystem the plan touches, the executor creates a private **staging directory** `.sheaf-txn-<txn>/` exclusively (`mkdir`, which fails if it exists) at the topmost worktree directory on that filesystem. It holds an `OWNER` file (store id, generation id, txn) and is fsynced with its parent. An existing entry refuses the plan. Staging directories are hard-ignored by capture, watcher, and Git (`.git/info/exclude`).
   * **Intent:** append `TxnBegin { id, plan }` together with the transaction's new Sheets and DirOps as one WAL batch and **publish** it (§6.1 `publish_batch`). The plan names each step's staging entry. Their ids are `plan.id + 1, …` in plan order. A batch is atomic under torn-tail recovery: either the intent and its records are all durable, or none are. No tracked-path mutation or displacement happens before the intent is published; private staging reservation is the sole pre-intent namespace change.
   * **Limits:** batches are bounded by the frame limits of §6.1, and a plan that would exceed them is refused before the intent.
3. **Materialize:** apply each step through the visible path (§4.7):
   * **Step kinds.** Every step has a fixed **name tuple** `(path, slot)`, where `slot = .sheaf-txn-<txn>/<step>` is recorded in the intent. The slot is the second exchange operand. Before the step, it is empty or holds Sheaf's own staged image.
     * *Replace* (file → file, symlink, or kind change at the same path): write and fsync the post-image at `slot`, then `renameat2(slot, path, RENAME_EXCHANGE)` (macOS `renamex_np(RENAME_SWAP)`). Afterwards `slot` holds the displaced entry.
     * *Create:* write the post-image at `slot`, then `renameat2(slot, path, RENAME_NOREPLACE)` (macOS `RENAME_EXCL`). If this fails with `EEXIST`, the occupant (file or subtree) is **drift**: it is captured, the step stays pending, and it is reported. A create is never promoted to a replacement without a new plan.
     * *Remove:* `renameat2(path, slot, RENAME_NOREPLACE)`. The slot is empty by construction, so the move cannot clobber anything.
     * *Directories:* new parents are created by earlier steps in the plan, as `mkdir` at `slot` followed by a no-replace move, so every path's parent exists before its step. The staging directory sits at the top of the filesystem's part of the tree, so it always exists.
     * *Durability:* after every rename, fsync the destination directory, and the source directory too when they differ.
   * **Telling the images apart:** both names are inspected, and staging ownership comes from the private staging directory, not from content.
     * Before the exchange, `slot` holds Sheaf's staged final image and `path` holds something else.
     * After the exchange, `path` holds the final image and `slot` holds the displaced entry.
     * If both hold the final typed image, the displaced entry is identical to an image already in the store, so deleting it loses nothing.
   * **Inspect what was displaced:**
     * equals the expected initial typed image → delete it. For a `Dir`, "equal" also requires its **occupancy**: after displacement, its children must be exactly those the step was allowed to remove (for a planned removal of an empty directory, none).
     * a user's save that raced in → **make it durable first**: put its bytes as a blob and publish a `Drift { txn, step, attempt, image }` record. Only then restore it by the swap-back protocol below. Each exchange attempt is numbered, and `(txn, step, attempt)` is the displacement's durable identity.
     * an unexpected **subtree**: a directory where a file was expected, or a directory with unexpected children (for example, a tool created `d/save` between preflight and the removal of empty `d`). It is kept intact in the slot and never passed through file-image cleanup.
       * Its `Drift` image is a **tree manifest**: every entry's path and typed image, with blobs for every file. The manifest is published durably before anything else happens.
       * The subtree is then restored as a unit by the swap-back protocol; restoration never requires an absent path to be an exchange operand.
       * A manifest observation is consumed only once every entry is covered by the consuming transaction's `Consume`. Its blobs stay GC roots until that `TxnCommit`.
   * **Swap-back:** after publishing the parked image's observation, attempt `renameat2(slot, path, RENAME_NOREPLACE)` (macOS `RENAME_EXCL`). This restores a removal when `path` is absent. On `EEXIST`, exchange the two existing entries and inspect the newly displaced entry by the same rules. On `ENOENT` caused by a concurrent deletion, retry the no-replace move. Every attempted restore or exchange consumes the budget `materialize.max_exchanges` (default 3), including race failures; every successful move/exchange fsyncs both directories when they differ. A newly displaced user image is published before any next attempt. Sheaf's own staged image is removed only after full typed-image and directory-occupancy checks. At the budget limit, **no further namespace change is made**:
     * a `Drift { …, exhausted: true }` record is published, so recovery never restarts the loop
     * every displaced user image is already durable, and whatever is currently visible is reported
     * the path stays **pending** until reconciliation settles it

     Without writer exclusion Sheaf never promises which concurrent image ends up live; it only promises that none is lost (I2).
   * **Cleanup:** after commit and the open-handle grace period, only entries whose complete typed image or manifest is durably recoverable may be removed, after checking `OWNER`. An absent `TxnBegin` is **not** proof that a staging directory contains only staged post-images: repair or GC may have removed the evidence. Startup conservatively inventories unmatched nonempty staging directories as **recovery artifacts**, retaining them in place with their ownership information; it never recursively deletes them. If the original path mapping is unavailable, `sheaf recover --txn` can export the parked entries by slot name. They stay authoritative recovery state until captured or explicitly discarded. Empty owned staging directories may be removed after inspecting their entries.
   * **Limits:**
     * *Open handles:* a process writing through a descriptor opened before the exchange writes into the displaced inode. Displaced inodes that held user data stay in their slot for a grace period, and later changes there are captured best-effort. The staging directory is removed only after the grace period.
     * *No atomic exchange:* where it is unavailable (older kernels, some filesystems), the fallback is check-then-rename. That race window is documented, and the guarantee there is best-effort.
     * *Tier F:* the daemon serializes the exchange against intercepted writes, so the race does not exist for writers that go through the mount.
   * Symlinks compare by target only; their modes are not meaningful.
4. **Commit:** append `TxnCommit { txn, drift }` and publish it. The mask changes in `plan.files`/`plan.dir` take effect at `TxnCommit` during replay, so transactions need no separate `MaskTransition` records.

**Recovery** runs at daemon start, before any new mutation is accepted:
* **Roll forward:** a `TxnBegin` without a `TxnCommit` rolls **forward**; the plan is deterministic.
* **Per step, inspect both names** of its tuple `(path, slot)`:
  * **Slot:** a user image found there is handled first.
    * If a `Drift` record for this displacement already names that image's **full typed-image digest** (kind, content hash, executable bit, symlink target, or manifest digest), it is **reused**; no new observation is issued. A payload hash alone never matches: a late executable-bit change is a new observation.
    * Otherwise the image is made durable (`Drift` record).
    * Then the step-3 loop restores it, unless the step is marked `exhausted`.
    * Sheaf's own image found there is deleted.
  * **Path holds the initial image (or a journaled intermediate state):** continue the step.
  * **Path holds the final image:** **fsync the file and its parent directory anyway**. A process that died after the rename but before the directory fsync would otherwise let a later power loss undo the rename after `TxnCommit` was made durable.
  * **Anything else is drift:** made durable (`Drift` record) before anything else, and never overwritten.
* **Drift observations:** each `Drift` record's Lsn is an **observation id**.
  * *Consumption:* an observation is consumed by a `Consume { obs, by }` record, written in the same batch as whatever it references. Consumption takes **effect at the durable `TxnCommit`** of the consuming transaction, for every form of `by`, and the observation stays a GC root until then. `by` takes one of these forms:
    * `Sheet(id)`: a capture Sheet that records the image
    * `Existing { file, mask }`: the image already equals a retained projection, so the capture is a no-op. For example, a racing tool wrote the exact post-image $P$, and the committed projection is already $P$.
    * `Path(dirop)`: an absence or path-only observation, recorded by a DirOp or a mode-only `Meta` Sheet
  * *Startup:* every startup drains **unconsumed** observations, even when their originating transaction has committed. Replay can't double-capture, because a consumed id is never drained again and a re-observed displacement reuses its id.
  * *Recording vs. placement:* recording an observation preserves its image in history but never rematerializes it. If the path now holds a newer image, that newer image is what reconciliation captures next.
  * *GC roots:* the blobs of unconsumed observations, pending intents, and every record needed to replay the WAL suffix. A store snapshot (§3.8.4) either carries outstanding observations or is not taken while any exist.
* **Afterwards:** every tracked file is reconciled against its projection (§4.1, startup reconciliation), and the transaction's paths settle (I1, I5).
* **Tests (§10.1 #11):** a crash after every exchange, a second save before swap-back, retry exhaustion followed by restart, an occupied staging reservation, an orphaned pre-intent staging directory, an acknowledged intent lost to repair while its slot holds the only user image, a racing save equal to the post-image, both directions of directory ↔ file, removal restored to an absent path, recreation just before restoration, a create under a new directory, a spelling-only rename, and process death followed by power loss.

Cross-file *semantic* dependencies are not detected (§1.2). The default UX makes Chapter- and OpGroup-level undo the primary path and runs the verify hook.

---

## 4. Layer 2: Capture & Provenance (`sheaf-capture`)

### 4.1 `CaptureBackend`

```rust
pub trait CaptureBackend {
    fn capabilities(&self) -> Capabilities; // the §2.1 row values for this backend
    fn run(&mut self, sink: &mut dyn CaptureSink) -> Result<()>;
}
```

* **`WatcherBackend` (Tier W, the default on every platform):**
  * *Linux inotify:* watches every non-ignored directory. `init` checks `max_user_watches` and fails with an actionable message when it is too low. `IN_Q_OVERFLOW` triggers a full rescan: compare `(size, mtime, ino, ctime)`, then content hashes.
  * *What inotify cannot see:* `inotify(7)` does not report changes made through `mmap`, and a directory created or moved in races with installing watches beneath it.
    * **Watch-then-scan:** every newly discovered or reclassified subtree (created, moved in, or exposed by an ignore-rule change) is watched first, then scanned, with events buffered during the scan.
    * **Periodic reconciliation:** a stat-tuple comparison of tracked files, bounded by `capture.reconcile_interval_s`, catches `mmap` writers.
    * **Mutation barrier:** before planning any mutation, the event queue is drained and the affected paths are reconciled.
    * **Projection equality** (I1) is defined at these reconciliation boundaries, not whenever the queue happens to be empty. Intermediate states the watcher never observed are not history.
  * *macOS FSEvents:* the event id is persisted so the daemon can resume after a restart.
  * *Windows `ReadDirectoryChangesW`:* Phase 4.
  * *Why inotify, not fanotify:* the default runs without capabilities and needs directory-entry names, close-write events, and rename pairing. Unprivileged fanotify exists on modern Linux, but lacks mount/filesystem-wide marks, permission events, and other writers' PIDs; those stronger capabilities require `CAP_SYS_ADMIN` ([fanotify_init(2)](https://man7.org/linux/man-pages/man2/fanotify_init.2.html)). It does not remove overflow, `mmap`, or content-read races. A privileged fanotify backend may be evaluated separately. Linux fsnotify is the kernel infrastructure beneath both APIs, not a third userspace subscription interface.
* **`FuseVfsBackend` (Tier F):** Linux first, opt-in, gated by §10.3.
* **Startup reconciliation (all tiers):** compare every tracked file's stat tuple against its last capture. Changed files are hashed and captured as drift (`actor = offline`). Untracked paths under watched directories are discovered by a scan and captured or classified. Volatile files are re-scanned into the ring.

### 4.2 Tier F: In-Place Mount

* **Backing I/O:** before mounting FUSE over `repo_path`, open `dirfd = open(repo_path, O_DIRECTORY)`, and perform all backing I/O through `openat(dirfd, ...)`. Real files never move.
* **`sheaf up`** refuses when processes hold a cwd or fds under the repo (from `/proc`). It lists them; `--force` overrides. **`sheaf down`** lists `EBUSY` holders; `--lazy` uses `umount -l`.
* **Daemon death:** a dead FUSE server leaves the mount returning `ENOTCONN` until it is unmounted; the underlying files are intact but unreachable. Requirements:
  1. **Phase 2:** a supervisor (systemd `ExecStopPost`, or the CLI watchdog) lazy-unmounts within 1 s of daemon death. The project drops to Tier W and runs startup reconciliation. Processes whose cwd was inside the detached mount must re-enter it (`cd .`); `sheaf status` lists them. Binary upgrades use the same path: lazy unmount, restart, remount.
  2. **Phase 4:** zero-downtime worker restart. A minimal `sheaf-mountd` holds `/dev/fuse` and hands it to a new worker through `SCM_RIGHTS`. Requests the dying worker had read but not answered would hang their callers unless the kernel resends them, so this depends on `FUSE_NOTIFY_RESEND` / `FUSE_HAS_RESEND` **[verify]** kernel support.
* **Writes that bypass the mount:** sandboxes or containers that do not see the mount write to the backing tree directly. Linux has no `inotify_add_watch` on a dirfd, and paths under `repo_path` resolve into the mount, so the backing tree cannot be watched by its normal path.
  * **Phase 2:** periodic and on-demand stat reconciliation of the backing tree through `openat(dirfd, …)`. Anything found is captured as drift, and the daemon's own backing writes are excluded.
  * **Phase 4 (live watching), two candidates:** watch through `/proc/self/fd/<dirfd>/<rel>` magic-link paths, which resolve to the shadowed tree **[verify]**; or run `sheafd` in a private mount namespace where the backing directory is bind-mounted at an internal path before the overmount **[verify]** (mount propagation must still expose the FUSE mount to the user).
* **`FUSE_PASSTHROUGH`:**
  * It requires Linux ≥ 6.9, and registering backing files requires `CAP_SYS_ADMIN` **[verify]**. The unprivileged default therefore runs without passthrough. It relies on kernel caching (entry/attr timeouts, `FOPEN_KEEP_CACHE`) with explicit invalidation, but **never the writeback cache for tracked files**: writeback caching can acknowledge writes before the daemon sees them, which contradicts write-through (§4.4). Passthrough is an optional privileged mode.
  * Common distribution kernels lack it: Debian 12 (6.1), Ubuntu 24.04 GA (6.8), RHEL 9 (5.14) **[verify]**.
* **Metadata cost:** `lookup`, `getattr`, and `readdir` always go through the daemon, with or without passthrough. They dominate `git status`, `rg`, and LSP indexing, which is why §10.3 budgets these workloads end to end.
* **Ignored subtrees** are decided at directory-entry lookup by the classifier (§4.3). They are served through passthrough when it is available.
* **`allow_other`** is off by default. Docker bind mounts and other users need it, which in turn needs `user_allow_other` in `/etc/fuse.conf`. This is documented, not automated.
* **macOS:**
  * **macFUSE:** its FSKit backend (`-o backend=fskit`) requires macOS 15.4+. Per the macFUSE wiki it does not yet support the FUSE notification API, implements few kernel mount options, and has lower I/O performance than the kext backend. Without notifications, `notify_inval_*` is unavailable (§4.7). Restriction of FSKit volumes to `/Volumes`, and the reported mount-path encoding bugs (spaces, URL-encoded characters), are **[verify]**. If in-place mounting is impossible, macOS stays on Tier W and Views use a separate path.
  * **FUSE-T:** offers NFSv4 and SMB3 backends, plus an FSKit backend on macOS 26+ (per its README). It gets a separate backend evaluation.
  * macOS Tier F stays in Phase 4.
  * Draft 1's "backing directory swap" is dropped, because it moves the repo and breaks absolute paths.
  * Mount state lives in the project's `.sheaf/run/`, not in `~/.sheaf`.

### 4.3 Path Classification

Every path falls into one of three classes: **tracked**, **volatile**, or **hard-ignored** (`.git/`, `.sheaf/`).
* **Rule sources:**
  * nested `.gitignore`, `.git/info/exclude`, and `core.excludesFile`
  * `.sheaf/ignore`
  * built-in editor litter patterns: `.*.sw?`, `4913`, `*~`, `.#*`, `#*#`, `*___jb_tmp___`, `*___jb_old___`

  Edits to rule files apply live, without a daemon restart.
* **Volatile** (ignored by Git, not hard-ignored): no Sheets. Small files (`≤ volatile.max_file_bytes`, default 1 MiB) outside `volatile.exclude` (default `target/`, `node_modules/`, `.venv/`, `dist/`, `build/`) are mirrored into a bounded LRU **recovery ring** (`volatile.ring_bytes`, default 256 MiB). `sheaf recover <path>` restores the bytes Git never tracked, `.env` included. The ring stays local and can be purged (§8).
* **Litter** never receives a FileId unless it survives longer than `capture.litter_grace_ms`.
* **`.git/`** is never tracked. It is watched separately for the Git state machine (§5.4).

### 4.4 Save-Cycle State Machine (Tier F)

* **Write-through:** `write()` reaches the backing file before the request is answered. User bytes are never held only in daemon memory, so a crash cannot lose acknowledged writes.
* **Capture point:**
  * release of the **last** write-capable handle on the inode; dup'd and shared handles are counted, and `FLUSH` fires on every close, so `FLUSH` alone is not a boundary
  * or `fsync`
  * or every `capture.max_open_ms` (default 5000) for long-lived writers: logs, `MAP_SHARED` mappings, SQLite

  The capture reads the backing file and diffs it against the last projection.
* **No intermediate states:** truncate-then-write states are never captured, because capture waits for release.
* **No blind coalescing for interactive saves:** each release with a non-empty diff produces one Sheet.
* **Bulk writes:** when one session writes more than `opgroup.min_files` files within `opgroup.window_ms`, the Sheets join one OpGroup. They are still per-file Sheets, but display and undo treat the group as one unit. A `cargo fmt` over 500 files is one OpGroup, not 500 unrelated entries.
* **Tier W:** capture happens on `IN_CLOSE_WRITE` / `IN_MOVED_TO` after `capture.settle_ms` (default 75). The bytes read may already include a later write (§2.1).

### 4.5 Save-Pattern Catalog

Every pattern is backed by recorded syscall traces (`strace` / `fs_usage`) per tool and version, replayed in tests against both tiers (§10.2). Tool attributions are examples to confirm per version **[verify]**.

| # | Pattern | Example tools | Handling |
| :--- | :--- | :--- | :--- |
| 1 | In place: `open(O_TRUNC)` → `write` → `close` | many editors, `cp` onto an existing file | One Sheet at last release |
| 2 | Temp + `rename(tmp, dst)` | atomic-save editors, formatters, `sed -i` | Keep `dst` FileId; diff the temp bytes against the `dst` projection; the temp never gets a FileId |
| 3 | Backup-by-rename: `rename(dst, dst~)`, then create `dst` | vim (`backupcopy=no`) | Path-reuse rule keeps `dst`'s FileId; `dst~` is litter |
| 4 | Probe file create/unlink | vim `4913` | Litter; never tracked |
| 5 | Lock and autosave side files | Emacs `.#f` symlink, `#f#` | Litter; never tracked |
| 6 | Unlink + create of the same path | `git checkout`, generators | Path-reuse rule; OpGroup |
| 7 | Rename to a new path | `mv`, IDE refactors | `Move` DirOp, FileId kept |
| 8 | Rename onto a tracked `dst` from a long-lived tracked `src` | `mv a b` over an existing `b` | Overwrite precedence (§3.7): keep `dst` FileId, record content/kind/mode changes there and `Unlink` for `src` in one transaction; undo/redo of that transaction restores/reapplies both sides |
| 9 | Long-lived writer / `MAP_SHARED` | logs, SQLite | Periodic capture (`max_open_ms`), or classify as volatile/`lww` |

### 4.6 Multi-Actor Concurrency (`last_read_mask`)

**Session key resolution** (first match wins):
1. `SHEAF_SESSION` / `SHEAF_ACTOR` in the caller's environment. On Linux this is read from `/proc/<pid>/environ`, which same-user processes can read.
2. Registration over the control socket by an editor or agent integration. The MCP server registers its client's process tree.
3. The nearest ancestor process that matches the `[actors]` table (exe name → actor).
4. `unknown`.

PID availability under macOS FSKit is **[verify]**. In Tier W, only (1) and (2) apply, through integrations that announce their writes.

**Read tracking (Tier F):**
* **Provenance:** the base a save was edited from is **authoritative** only when it is bound to that save:
  * an integration reports the generation its buffer was loaded from and is being saved over
  * or the bytes are written through the same handle that read them (an in-place writer), and the handle saw no change, and no pending write or truncate occurred while it was open

  Opens are recorded per session as **hints**. A later unrelated open never upgrades a hint to authority: a probe reopen after another actor's save says nothing about the buffer being saved. Handles are marked ambiguous as soon as the backing bytes can change (a write, truncate, or pending write), not only when a mask commits.
* **Episodes and hints:** each file has a **revision counter**. It is bumped by every committed change to the file's projection: captures by any session, and Sheaf's own undo, redo, rewind, and apply, even when requested by the same session. A session's hint for a file holds the revision it first read in the current **episode**.
  * *Episode lifetime:* an episode starts at the session's first read and survives handle close, because the buffer may outlive the handle. It ends only when that session saves the file (its buffer then equals what it saved) or the session ends (process tree exit or integration deregistration).
  * *Newer opens:* they never retire an older hint, since a newer open does not prove the older buffer is gone.
* **Provenance on save** is checked before the `current == last_read_mask` fast path. *Intervening* means any revision bump after the base revision other than this save itself. Writer sessions and actor labels never excuse one: a Sheaf undo requested through the same editor's integration still counts. The table is total:

  | Base | Intervening revision? | Outcome | Recorded as |
  |---|---|---|---|
  | authoritative | no | **fresh** | ordinary Sheet |
  | authoritative | yes | **stale** | stale-write path below (merge or `stale_write` policy) |
  | hint | no | **hinted** | ordinary Sheet, `provenance = hint` |
  | hint | yes | **possible stale** | writer-wins `STALE_WRITE` Sheet listing the intervening Sheets, **never auto-merged** |
  | none (evicted, daemon restart, never read) | — | **unknown** | writer-wins, blind (`parents = current`), `provenance = unknown`, reported as uncertain |

  Every writer-wins save preserves the actual pre-save projection in history. With a recorded base, it also exposes the candidate intervening delta; without one, it reports unknown provenance rather than inventing that delta. Inspection and explicit reapplication are described in step 4 below. The editor alone is responsible for coherence between buffers of one session, and that covers only saves the editor itself controls.
* **Auto-merge** (step 3 below) happens only with authoritative provenance.
* **Cache and passthrough:** tracked files never use the writeback cache, so `write()` reaches the daemon. Changes invalidate the page cache (`notify_inval_inode`).
* **Temp-swap writes:** a write to `dst` through a temp file uses that session's episode hint for `dst`.
* **Blind writes:** a session with no recorded read writes blind: `parents = current mask`.
* **Unobserved paths:** reads and writes via `mmap`, or that bypass the mount, are not tracked.

**Stale write** (`current ≠ last_read_mask`):
1. Diff the new bytes against `project(last_read_mask)`, giving $S_{new}$ with `parents = last_read_mask`.
2. **Stale-base predicate**, over $S_{new}$'s own ops; the ordinary §3.6.1 detector is unchanged. A dependency is *live* if it is visible under `current`. The merge is refused (the hazard path) if
   * any insert's anchor byte, $L$ or $R$, is not live (the writer edited text that has since been turned off; *example R1-8*: `x=1` → `x=2` after `x=1` was undone). `ROOT`/`END` anchors and bytes created by earlier ops of the same Sheet are never missing dependencies.
   * any delete targets a byte that is not live: already deleted under `current`, which is a redundant delete, or no longer present, which is an edit to vanished text
   * the read was ambiguous
   * the file's kind is `TextLww`/`Binary`/`Symlink`, or the write changes the kind (never merged under any policy)

   `ConcurrentOverlap` is then checked as before for the transition `current → current ∪ {S_new}`.
3. **No hazard:** disk becomes `project(current ∪ {S_new})` (a capture step, §3.9 step 1), and the writer is notified through its integration channel if it has one. A tool that compares against its last read will then see the file as modified, which is correct, because another actor did write it.
4. **Hazard:** the `conflict.stale_write` policy applies. The default is `merge_or_writer_wins`: the writer's bytes are recorded as a sequential Sheet against `current`, so disk matches what the writer expects. That Sheet is flagged `STALE_WRITE` and stores the session's `last_read_mask`. The alternatives are `writer_wins` (never merge) and `conflict_markers` (text only; non-text and kind-changing writes fall back to `writer_wins`).
   * *What toggling can't do:* the intervening Sheets stay **ON**. Their effect is hidden by the replacement, not undone, so `redo` and `view apply` add nothing, and undoing the `STALE_WRITE` Sheet would also drop the writer's unrelated changes.
   * *Inspection:* `sheaf show --stale <sheet>` always exposes the actual pre-save image (`project(sheet.parents)`), saved image, and overwritten ranges. With a recorded read base, it additionally shows the candidate intervening delta `project(stale_base) → project(sheet.parents)`, labeled with its provenance. Without a recorded base, that delta is **unknown**, not inferred. Expired references return `ExpiredReference` rather than silently substituting another state.
   * *Explicit reapplication:* `sheaf reapply --stale <sheet>` requires a retained recorded base. It is a **three-way** operation: base $L = project(stale_base)$, effect $P = project(sheet.parents)$, and current projection $C$. Compute $L \to P$ and $L \to C$ in base coordinates and detect overlapping replacements/deletions or insertions into the same gap **before** constructing any sequential Sheet. Identical changes coalesce; disjoint changes merge. Any other overlap returns a conflict without writing, or produces text conflict markers only with explicit `--conflict-markers`. Non-text/kind conflicts refuse. Thus restoring `x=1` over a later `x=3` conflicts rather than silently winning. Only after this check does the operation construct a new Sheet against current, run the normal transition detector and authorization, and publish a transaction. Unknown-base saves support inspection/export and a deliberate new edit, not automatic reconstruction of an intervening delta.

### 4.7 Materialization Writes & Editor Reload

* **Through the visible path:** daemon-originated writes (undo, rewind, merge) go through the visible path. In Tier W that is the normal path. In Tier F, the worker writes through the mount from a dedicated thread, and capture recognizes those writes by the daemon's own PID and does not re-capture them.
* **Why:** the kernel then emits the fsnotify events that editors and LSPs rely on. Tier F on Linux also calls `notify_inval_inode` / `notify_inval_entry`. macFUSE's FSKit backend lacks the notification API, so macOS Tier F would rely on fsnotify alone. Writes through the backing dirfd emit no events on the mount **[verify]**, so they are forbidden for materialization.
* **Dirty editor buffers:** an editor holding unsaved changes may later save stale content over an undo.
  * Tier F read tracking turns that save into a stale write (§4.6).
  * Tier W captures it as a normal Sheet that reverts the undo: recoverable, but not prevented.
  * Editor integrations (Phase 3) close the gap by reporting dirty buffers to the transaction planner as a `DirtyBuffer` hazard.

### 4.8 Editor Buffer Capture (integrations)

Editor integrations may stream pre-save buffer edits as `Draft` records, keyed by file and session.
* Drafts never affect masks or disk.
* On save, the resulting Sheet links its drafts (`drafts: Range<Lsn>`). `sheaf log --drafts` shows keystroke-level history, and `sheaf recover --draft` returns unsaved buffer content after an editor crash.
* **Native undo fall-through:** when an editor's own undo stack is exhausted, the integration asks Sheaf for the file's previous Sheet.

---

## 5. Layer 3: Chapters, Branches, Views, Grep, Git

### 5.1 Chapters, Branches & CLI

```rust
pub struct Chapter {
    pub id: ChapterId,
    pub view_id: ViewId,
    pub label: String,
    pub scope: ActorScope,
    pub lsn: Lsn,
    pub pinned: bool,           // pinned chapters block retention (§3.8.3)
    pub git: Option<GitRef>,    // commit sha / reflog entry for git chapters
}
pub enum ActorScope { Actor(ActorId), Session(SessionKey), All }
```

* **No stored masks:** masks at any Lsn are reconstructed from WAL mask transitions. Snapshots are cached every N transitions. This replaces draft 1's per-file `start_masks`, which cost O(files) per Chapter.
* **Span:** `[lsn, next chapter in the same view with an overlapping scope)`.
* **Undo scope:** `undo --chapter` targets only the span's Sheets from actors in scope. `--all-actors` widens it. Displays still show other actors' Sheets inside the span. A human's edits made during an agent's Chapter are therefore not undone with it.
* **Rewind:** restores masks *and* the PathMap at the Chapter's Lsn. Files created later are unlinked and files deleted later are relinked, all through DirOp toggles, so it is recoverable. It is an exact historical state and therefore hazard-free (§3.6), with two exceptions:
  * *Untracked occupant:* a `PathCollision` with an untracked or volatile occupant (a file, or anything inside a subtree), including under path-limited rewind, is **refused** unless the user authorizes replacement (`--replace-untracked`). When authorized, each occupant is first preserved as a durable, transaction-owned blob named in the intent. It is recoverable with `sheaf recover --txn` and is a GC root until retention expires it. This is independent of ring eligibility and eviction; the volatile ring is never the only copy.
  * *Expired target:* a target whose historical mask has expired through compaction or re-genesis (§3.8.4) is refused with `ExpiredReference`.
* **Branches:** rewind, and any edit after a rewind, names the abandoned state `tip-<lsn>` if it has no name yet. Branches are mutable names carrying optional key/value metadata.

**Timeline references:** a SheetId or Lsn prefix, `chapter:<label>`, `branch:<name>` (or bare), `@` (the live state), `@~N` (N transactions back), and timestamps (`"2 hours ago"`, `10:30`, ISO 8601).

| Command | Semantics |
| :--- | :--- |
| `sheaf init [--archive-legacy]` | Enroll a project; import Base (§6). Refuses v1 stores (§11). |
| `sheaf status` / `doctor` / `gc [--dry-run]` | Health; integrity sweep (§6.1); retention report and collection. |
| `sheaf chapter "<label>" [--scope …] [--pin]` | Stamp a Chapter boundary. |
| `sheaf log [path] [--follow] [--drafts] [--json]` | Chapters, OpGroups, and Sheets with `[ON]`/`[OFF]` badges, actors, and diff stats. |
| `sheaf undo <sheet\|--chapter ch\|--group g> [path]` | **Non-linear:** turn target Sheets OFF; preserves later edits, subject to policy. |
| `sheaf redo <…> [path]` | **Non-linear:** turn target Sheets back ON (with `ConcurrentOverlap` checks). |
| `sheaf rewind <ref> [path]` | **Linear:** exact historical state; creates a `tip-*` Branch for the abandoned state. |
| `sheaf diff <ref> [<ref>] [path]` | Delta between two references, or between a reference and the live state. |
| `sheaf compact <range> [--merge-chapters]` | Compaction (§3.8.1). |
| `sheaf commit [<range>] -- <git args>` | Diff the span since the last commit frame and run `git commit` (§5.4). |
| `sheaf branch list\|create\|rename\|delete` | Branch names and metadata. |
| `sheaf view spawn\|exec\|diff\|apply\|drop` | Views (§5.2). |
| `sheaf grep [flags] <pattern>` | Time-travel search (§5.3). |
| `sheaf recover <path> [--draft]` | Restore from the volatile ring or from drafts. |
| `sheaf purge <pattern\|sheet> ` | Redact recorded bytes (§8.3). |
| `sheaf up` / `down` | Tier F mount control. |
| `sheaf service install\|status` | User service management. |

Every command supports `--json` with a stable, versioned schema. Every mutating command supports `--dry-run`, which prints the transaction plan and its hazards.

### 5.2 Views

* **State:** masks plus a PathMap, a few KB.
* **Materialization (copy-on-divergence):**
  * *Tier F:* a child View shares the parent's **immutable** backing generation for files whose mask and path match. The first mutation of that path by **either** View breaks sharing: the writer gets a reflinked or copied backing file, and readers keep the generation they opened. A mutable inode is never shared on mask equality alone. Diverged files live in `.sheaf/derived/views/<name>/upper/`.
  * *Tier W:* `spawn` reflinks the tree where the filesystem supports it (Btrfs, XFS, APFS) and copies otherwise. Hardlinks are forbidden, because writes would go through to the parent.
  * "Zero-copy" therefore holds only for unchanged files under Tier F.
* **Location:** by default `views.root = ".sheaf/views/{view}"`, inside the repo. `.sheaf/` is hard-ignored by Sheaf and Git-ignored, so a View never contains `.sheaf/`, and gitignore-aware tools in the main tree (`rg`, `fd`, Git, most LSP file walkers) skip it. This placement comes with three requirements:
  * **Upward-discovery boundary:** tools run *inside* a View search parent directories for project roots: Git (`.git`), Cargo (workspace root), Node (`node_modules`), config cascades (`.editorconfig`, ESLint, Prettier), and direnv (`.envrc`). Without a boundary, `git commit` inside a View would commit to the main repo. Every View therefore gets a `.git`: a real linked worktree when the project uses Git (see below), otherwise a stub gitfile that makes Git fail instead of climbing **[verify]**. `view exec` also sets `GIT_CEILING_DIRECTORIES`. Cargo stops at a View's own workspace manifest. Node resolution may still reach the main repo's `node_modules`, which matches read-only sharing unless the View has its own.
  * **Tools that ignore `.gitignore`:** some main-tree tools can still pick up `.sheaf/views/`, for example TypeScript's default `include` glob, some test runners, and editor file watchers **[verify per tool]**. `sheaf init` prints the exclusions to add. Setting `views.root = "../{repo}@{view}"` moves Views outside the repo instead.
  * **Watching:** Tier W hard-ignores `.sheaf/`, so each View root is registered as a watch root of its own.
* **`view exec` (Linux):** a user + mount namespace binds the View at the repo's own path for the child process tree, so absolute paths match. **[verify]** that unprivileged user namespaces are available; some distributions restrict them. macOS has no mount namespaces, so `exec` runs with its cwd at the View path.
* **Ignored paths:**
  * Per-View copy-on-write by default: a View has its own `target/`, and `npm install` inside a View writes to that View only.
  * `views.shared_readonly` (Tier F) mounts the parent's copy read-only, so writes fail with `EROFS` instead of polluting the parent.
  * Tier W isolates ignored paths through reflink copies or `view exec` env injection (`CARGO_TARGET_DIR=…`).
* **Git inside a View:** when the project uses Git, `view spawn` creates a `git worktree add --no-checkout` at the View path and materializes the View into it. The View is then a real Git worktree as well as a Sheaf View. `--no-git-worktree` writes the stub gitfile instead.
* **`view apply <view> [paths]`:** an Apply transaction into the target View. For each file, the target mask gains the View-only Sheets. §3.6 `ConcurrentOverlap` and `PathCollision` run, and the policy applies.

### 5.3 Time-Travel Full-Text Search (`sheaf grep`)

**Architecture:** an async, WAL-tailed **line-delta trigram index** backed by **Roaring Bitmaps**, with two-phase exact verification.

1. **Indexing (async, budgeted):**
   * *Cost:* on the write path, the only cost is an enqueue. Indexing still uses CPU, bounded by `index.cpu_share`.
   * *What is indexed:*
     * **Live projections:** after every committed transition, the changed lines of each affected file's *new live projection*. Every state that was ever live is thus indexed, including states that only selective undo produces (`ab` + `X` + `c`, then undo of `X`, makes the live line `abc`, which no Sheet ever wrote).
     * **Inserted text:** for undone and overwritten matches, the post-edit text of every inserted line of every Sheet. It is a separate corpus that answers "which Sheet ever inserted this", not an index of historical projections.
     * **Base import lines.**
   * *Postings:* per-line trigrams map to **files**, never to state combinations, in three sets:
     * *Live set:* maintained by adding and removing each changed line's trigrams per file.
     * *Ever set:* only ever grows. Every line of every state that was ever live entered it as a changed line or a base import line, so it is a superset for every historical state of the file.
     * *Inserted-text set:* `(FileId, SheetId)`, for annotation.

     Trigrams that span `\n` are not indexed. Because candidates are whole files, a match spanning changed and unchanged lines still intersects to its file. For example, import `foo\nold\n`, edit `old` → `bar`, then overwrite with `baz`: `foo\nbar` is found live in the middle state, and historically afterwards.
   * *Case:* trigrams are case-folded (ASCII plus simple Unicode folding). Phase 2 handles exact case.
   * *Derived state:* the index is rebuildable from the WAL (I4). Compaction, re-genesis, and purge rewrite postings through the alias table.
   * *Recall guarantee:* files that are dirty or whose newest transitions are not yet indexed are **scanned** at query time, as is any query with no required trigram. Lag therefore never causes a false negative for live search.
     * *Historical search* verifies every **retained live state** of each candidate file: each distinct projection in its mask history within retention, deduplicated by projection hash. A combination that was never live is not a state and is not searched. The 20 ms target applies to live search; historical search is bounded by `--since` and by retention.
     * *Views:* live sets are qualified by View id.
2. **Phase 1 — recall:**
   * Extract the required trigrams from the literal or regex AST, dropping cross-line trigrams, so multi-line regexes still get a superset of candidates.
   * Intersect bitmaps to get candidate files: the live set for live search, the ever set for historical search, and the inserted-text set for inserted-text search.
   * Target: **< 20 ms** at 5,000 files / 50,000 Sheets **[aspirational]**.
3. **Phase 2 — exact verification:** replay the candidate files (hot trees or checkpoints), run `regex` over the spans, and annotate each match:
   * `[LIVE]`: visible in the active View
   * `[UNDONE · ch:"…" · s_14]`: currently toggled OFF
   * `[OVERWRITTEN · deleted by s_19]`: replaced by a later Sheet
   * `[VIEW: agent-auth · s_22]`: lives in another View
   * Filters: `--undone`, `--chapter <ch>`, `--actor <a>`, `--all-views`.

### 5.4 Git Interop (gitdir State Machine)

**Observation:** the gitdir is watched directly, never through the VFS.
* *Locating it:* a `.git` directory, or a `.git` file's `gitdir:` for linked worktrees, with `commondir` used for refs.
* *Inputs:* `HEAD`, `ORIG_HEAD`, `index.lock`, `MERGE_HEAD`, `CHERRY_PICK_HEAD`, `REVERT_HEAD`, `rebase-merge/`, `rebase-apply/`, `sequencer/`, `BISECT_LOG`, and the newest `logs/HEAD` entry.

**Classification** is by reflog message prefix: `commit`, `commit (amend)`, `checkout: moving from A to B`, `pull`, `merge`, `rebase (start|pick|finish)`, `reset: moving to`, `cherry-pick`. **[verify]** the exact formats across Git versions.

**States:**
* **`Idle` → `GitActive(kind)`** when `index.lock` or sequencer state appears. Worktree writes during `GitActive` that are attributed to Git (see *Uncertain attribution*) get `actor = git` and form one OpGroup per Git command.
* **`GitActive` → `Idle`** when `index.lock` has been gone for `capture.settle_ms` (with no sequencer state). The reflog only **classifies** the episode: if it advanced, its message names the OpGroup. If it did not (`git add`, `git status` refreshing the index), the episode ends unlabeled, as `git (index)`. A missing reflog entry never keeps the state active.
* **Uncertain attribution:** index and reflog diffs only classify an episode; they never establish who wrote a worktree path. `git add f` changes the index for `f` without writing `f`.
  * *Tier F:* a write during `GitActive` from a process that resolves to a non-Git session (§4.6) keeps that session's attribution.
  * *Tier W:* actionable Git attribution requires a trusted integration that identifies the Git writer and its capture, or an observed writer identity. Post-image equality with an index/tree entry is only compatibility evidence, never writer provenance: an editor's save may be exactly what `git add` stages.
  * *Uncertain captures:* without that provenance, every capture during the episode, including an editor save to the **same path** during an index-only command, is flagged `attribution = uncertain` and excluded from the actionable Git OpGroup unless the user includes it (`--include-uncertain`). This holds even when its bytes equal the final index entry.
* **`GitPaused`:** sequencer state exists, but there is no lock and no Git process (stopped rebase, merge conflict). Writes made during a pause are attributed normally, as human or agent. `--continue` starts a new OpGroup.
* **Chapters:** every Git OpGroup gets a Chapter with `actor = git`, a label from the reflog, and a `GitRef`.

**Commits:**
* *Frame record:* each commit creates a Chapter plus a **frame** record pairing the commit sha with the Lsn span since the previous commit frame. `sheaf commit` uses the frame as its default range.
* *Amend:* `commit (amend)` replaces the previous frame's sha.

**Branch switches:** recorded as a Git OpGroup plus a Chapter `checkout A→B`.
* There is no per-branch DAG in v2.0. `log --git-branch B` filters by the branch recorded at capture time.
* Draft 1's per-branch "HEAD-anchored bases" become Phase 4 **branch-bound Views**.
* Uncommitted edits that Git carries across a checkout remain ordinary Sheets.

**Undoing a Git OpGroup** (for example, per-file undo of a bad `pull`) is allowed. It never moves `HEAD` or refs, and `status` warns that the worktree now diverges from `HEAD`.

**Out of scope:**
* The index and staging area, and stash contents (`git stash push` is a Git rewrite of the worktree, so it becomes an OpGroup).
* Filters: Sheaf records worktree bytes after smudge, and LFS files as whatever the worktree holds.
* Submodules are not tracked.

---

## 6. Storage, Durability & On-Disk Layout

### 6.1 WAL & Integrity
* **Segments:** `wal/<seq>.log` inside the generation selected by `.sheaf/CURRENT` (§6.3), with a 64 MiB rollover target.
* **Records:** framed as `{ len, kind, flags, lsn, crc32c, payload }`, with a postcard payload. Records are grouped into batch frames (`magic, stored len, raw len, encoding, count: u32, crc32c`), one per `append_batch`, zstd-compressed per batch.
  * **Limits:** format limits are immutable and checked by readers: 1 GiB per encoded or decoded batch, 2³² − 1 records. The **write cap** `storage.max_batch_bytes` (default 256 MiB uncompressed) only constrains writers; lowering it never changes what a reader accepts. Planners refuse a transaction that would exceed it before writing its intent.
  * **Oversized batches:** 64 MiB is a segment **rollover target**. A batch larger than the target goes alone into a fresh segment.
  * **Frame layout:** this layout (u32 count) *is* format 1.0. The earlier u16 layout never shipped and is discarded, not migrated. A reader never treats an unsupported layout as a torn tail.
  * **Import:** a single batch with one Sheet and one DirOp per file is about 0.2 KB per file, so a 100k-file Base is ~20 MB: one batch.
* **Self-decoding segments:** the per-file `ParentsDelta` bases reset at every segment boundary, so any segment decodes without its predecessors (needed for segment GC and for `read_from`).
* **Torn tails vs. ambiguous tails** (last segment only):
  * **Publication watermark:** `wal/HIGHWATER` holds two checksummed slots, each `{ counter, acked: (seq, offset, last_lsn), reserved_lsn }`. Writes alternate between the slots, and the higher valid `counter` is current.
    * *Allocation:* Lsns are allocated from a durable reservation. `reserved_lsn` is extended by at most the **format constant** `LSN_RESERVE_CHUNK = 2¹⁶` per update (fixed in format 1.0, not configurable), and fsynced before use. Any allocation bound computed from a slot is therefore `reserved_lsn + LSN_RESERVE_CHUNK`.
    * *Slot writes:* each slot occupies one aligned 512-byte sector, written with `pwrite` and fsynced. Neither alignment nor a single syscall is an atomic-write guarantee. A partial write, power loss, or media damage can invalidate a slot; all take the fail-closed path below.
  * **`publish_batch`, the only durability barrier:** every "make durable" and "publish" in this document means these steps, in order:
    1. make the referenced blobs durable: write to a temp name, fsync the file, rename it to its final name, fsync the fanout directory, and also fsync `blobs/` when the fanout directory is new
    2. on rollover, fsync the new segment file **and the `wal/` directory**, so its entry survives power loss
    3. fsync the segment
    4. durably advance `HIGHWATER` past the batch

    A batch is **acknowledged** only after step 4. No dependent action may happen before its batch is acknowledged: materializing an intent, swap-back after a `Drift`, releasing the only displaced copy, or showing a commit. Group commit amortizes the fsyncs.
  * **Unacknowledged valid frames:** after a crash, complete CRC-valid batches past `acked` are **adopted**. They have survived process death, but possibly only in the page cache. Adoption first validates their records and referenced blobs, then runs `publish_batch` over them (fsync the segment and blobs, then advance `HIGHWATER`). Only then may recovery act on them. Their Lsns are within the reservation. Discarding them would also be safe, because nothing depended on them before acknowledgement.
  * **Clearly torn:** everything from the first invalid frame past `acked`: a short frame, an all-zero region, or bad magic, length, or CRC. None of it was acknowledged, so it is truncated automatically. The cut bytes are first quarantined durably under a unique non-overwriting name, `wal/quarantine/<seq>-<offset>-<unix_ns>.tail`.
  * **Ambiguous** (the store **fails closed**):
    * any damage **before** `acked` (media damage to acknowledged data)
    * **any damaged watermark slot**, even with a clean EOF. A lost newest slot can hide the loss of whole acknowledged frames, and EOF is no evidence of the acknowledged boundary. Slot damage needs power loss mid-`pwrite` or media damage, so it is rare, and failing closed costs only an explicit repair.
    * The repair latch `wal/REPAIR_REQUIRED` is written and fsynced *before* the active log is touched, and the bytes are quarantined.
    * The store then opens **read-only**: no recovery roll-forward, no materialization, no captures.
    * `sheaf doctor` reports it.
  * **Repair:** mutable reopen requires an explicit `sheaf doctor --repair`. It publishes a **new store generation** through the same `CURRENT` switch as purge (§8.3):
    * *New generation:* a **recovery snapshot** (§3.8.4) produced by replaying the valid source under its own `GENERATION` header, which also covers gaps inherited from earlier repairs and purges. Its suffix starts with a required `Repair { discarded_from, next_lsn }` record, and a fresh `HIGHWATER` is computed from the new encoding. No old segment is carried, so no inherited gap needs describing. Pending intents ride in the recovery snapshot and are resumed after the switch.
    * *Lsn allocation:* with $B$ the allocation bound (the valid slot's `reserved_lsn + LSN_RESERVE_CHUNK`), the generation's `suffix_start_lsn` is `B + 1`. The `Repair` record takes it, and `next_lsn = B + 2`. No Lsn that may have been issued is ever reused, the `Repair` record's included.
    * *Discarded intents and surviving slots:* `discarded_from` and the old allocation bound $B$ define a publication-uncertain interval `(valid_cut_lsn, B]`, carried in the recovery snapshot and `Repair` record. A staging directory from that interval may hold the only surviving displaced image even if its intent is unreadable. Inventory and retain it as a recovery artifact (§3.9); never classify it as a disposable pre-intent orphan merely because replay has no `TxnBegin`. Retain unmatched staging artifacts from older generations as well. If no trustworthy allocation bound survives, mutable repair refuses rather than reusing ids.
    * *Crash safety:* a crash at any repair step leaves either the old, latched generation or the complete new one. The latch is cleared by switching away from its generation.
  * **Generation header:** every generation holds a checksummed `GENERATION` file `{ id, base_lsn, suffix_start_lsn, reserved_floor }`.
    * `base_lsn` is the last Lsn of the carried prefix, or of the base snapshot.
    * The reader requires the first suffix record to have exactly `suffix_start_lsn`; this is the **only** gap the reader accepts. Ordinary continuity applies everywhere else.
    * `suffix_start_lsn` must exceed the previous generation's allocation bound, and `reserved_floor` (the new `HIGHWATER`'s initial `reserved_lsn`) is at least `suffix_start_lsn`. Initial enrollment has no predecessor: `base_lsn = 0`, `suffix_start_lsn = 1`, and both watermark slots are initialized and made durable before the first mutation.
    * Purge and repair use this one rule. Damaged allocation metadata with no provable bound refuses mutable repair; a valid prefix alone is not an allocation bound.
  * **Not torn:** record-level failures inside a batch whose frame CRC verifies (record CRC, Lsn gap, unknown required kind, payload decode) are corruption. They are an error, never truncated.
* **Record kinds:** a versioned, additive enum. Each kind is flagged *skippable* or *required*: a reader skips unknown skippable kinds from a newer minor version and refuses unknown required ones. Kinds enter with the phase that needs them:
  * *Phase 0/1:* `Sheet`, `MaskTransition`, `DirMaskTransition`, `DirOp`, `TxnBegin`, `Drift { txn, step, attempt, image, exhausted }` (a durable observed image, §3.9), `Consume { obs, by }` (§3.9), `TxnCommit { txn, drift }`, `Chapter`, `Import`, `Compact`, `Regenesis { …, base_mode }`, `Repair { discarded_from, next_lsn }` (declares the publication-uncertain interval, §6.1)
  * *Phase 1.5:* `Branch`
  * *Phase 3:* `View`, `Frame`, `Draft`, `Purge`

  Conflicts are Sheets with a flag (§3.6.2) and need no record kind of their own.
* **Durability:** with `storage.fsync = "batch"`, group commit happens at most every `batch_ms` (default 10). With `"always"`, every record is fsynced. A capture becomes visible in `log` only once its batch is durable. In Tier F, a user's bytes are as durable as the application's own `fsync` makes them, independent of the WAL.
* **Blobs:** content-addressed (`blobs/<b3[0..2]>/<b3>`), zstd-compressed, written and fsynced before the WAL record that references them.
* **Derived state** carries the WAL Lsn it reflects and is rebuilt when it lags or fails validation: per-file Sheet extracts, materialized state, checkpoints, the index.
* **`sheaf doctor`:** read-only. It checks frame CRCs, Lsn continuity, blob presence and hashes, derived-state Lsns, pending transactions, and whether `.sheaf/` is ignored by Git.
* **Import (`init`):** streams every tracked file into blobs and emits one `Whole` Sheet per file in a single Import transaction (one batch, see the limits above), anchored to `HEAD` when Git is present. Throughput target ≥ 100 MB/s **[aspirational]**.
* **Git hygiene:** `init` adds `.sheaf/` to `.git/info/exclude` and recommends adding it to `.gitignore`. `doctor` fails if `.sheaf/` is tracked.
* **Format versioning:** `.sheaf/FORMAT` holds the magic line `sheaf-v2-store` and a `major.minor` format version, starting at `1.0`. The magic never relies on a number: v1 stores record `format_version = 2` in `config.toml`. The daemon refuses unknown major versions, and minor-version migrations are explicit (`sheaf migrate`).

### 6.2 `.sheaf/config.toml`
```toml
[conflict]
policy = "strict"                    # provisional — set by the Phase 1 hazard study
cross_line_boundary_safe = true
cascade_limit = 20
stale_write = "merge_or_writer_wins" # | "writer_wins" | "conflict_markers"

[verify]
command = ""                         # e.g. "cargo check --workspace"
timeout_s = 120
on_fail = "report"                   # | "revert"

[capture]
backend = "watcher"                  # | "fuse"
settle_ms = 75                       # Tier W settle window, Git state machine
max_open_ms = 5000                   # Tier F periodic capture of long-lived writers
max_text_bytes = 2097152
litter_grace_ms = 2000
reconcile_interval_s = 60            # Tier W periodic stat reconciliation (mmap writers, missed events)

[materialize]
max_exchanges = 3                    # bounded swap-back loop per step (§3.9)

[identity]
reuse_window_ms = 2000

[opgroup]
min_files = 5
window_ms = 500

[classify]
lww = ["Cargo.lock", "package-lock.json", "pnpm-lock.yaml", "yarn.lock", "go.sum", "*.min.js", "*.map"]
binary = []
text = []

[volatile]
ring_bytes = 268435456
max_file_bytes = 1048576
exclude = ["target/", "node_modules/", ".venv/", "dist/", "build/"]

[storage]
fsync = "batch"                      # | "always"
batch_ms = 10
zstd_level = 3
checkpoint_interval = 256            # Fugue-tree checkpoint every N sheets per file
max_batch_bytes = 268435456          # WAL batch limit; larger plans are refused before the intent

[retention]
horizon_days = 90                    # omit for infinite retention
compact_within_chapters_older_than_days = 30
# pinned chapters block retention; `sheaf gc --dry-run` reports them

[index]
fts_enabled = true
async_workers = 2
cpu_share = 0.25

[agents]
may_undo_actors = ["self"]           # agents may undo only their own sheets by default

[secrets]
scan = false

[views]
root = ".sheaf/views/{view}"         # or "../{repo}@{view}" to keep Views outside the repo
shared_readonly = ["node_modules/"]

[actors]                             # exe name → actor, used for Tier F attribution fallback
# "code" = "human/vscode"
```

### 6.3 Backing Store Layout
```text
.sheaf/
├── FORMAT                      # "sheaf-v2-store" + "1.0"
├── CURRENT                     # names the authoritative store generation (§8.3)
├── config.toml
├── ignore                      # unioned with git ignore sources
├── gen-<n>/                    # one store generation; a new one only on purge or repair
│   ├── GENERATION              # { id, base_lsn, suffix_start_lsn, reserved_floor } (§6.1)
│   ├── rules                   # persistent redaction rules (§8.3)
│   ├── wal/<seq>.log           # source of truth (+ snapshot-<lsn>.bin, HIGHWATER, quarantine/, REPAIR_REQUIRED)
│   └── blobs/<b3[0..2]>/<b3>   # content-addressed, zstd
├── derived/                    # rebuildable from wal/ + blobs/
│   ├── files/<file_id>.sheets.zst
│   ├── checkpoints/<file_id>/<lsn>.fugue.zst
│   ├── state.redb              # materialized masks, PathMap, chapters, branches, alias table
│   ├── views/<view>/upper/     # Tier F diverged-file storage
│   └── index/trigrams.idx
├── views/<view>/               # View roots (default `views.root`, §5.2)
├── volatile/ring/              # recovery ring for git-ignored files
├── ingress/                    # redacted captures staged during a generation switch (§8.3)
└── run/                        # control socket, mount state, locks
```

---

## 7. Agent Interface & Permissions

* **One schema, two front ends:** the MCP server (stdio) and the `--json` CLI share it.
* **Write gating:** read tools are always allowed. Mutating tools require `SHEAF_MCP_ALLOW_WRITE=1` in the server's environment.
* **Attribution:** the MCP server sets `SHEAF_SESSION` for its client and registers the client's process tree (§4.6), which keeps Sheet attribution and Chapter scopes per agent.
* **Permissions:** with `agents.may_undo_actors = ["self"]`, an agent may change only its own Sheets and DirOps.
  * *Final plan:* authorization applies to the **final plan**, checked before the intent, after alias resolution and policy expansion. This covers every Sheet and DirOp a transaction toggles, including those added by `Cascade` and the indirect toggles of `rewind` and `view apply`.
  * *Compaction:* it preserves provenance: `S*` records the actor set of its members, and mixed-actor compaction requires permission for every actor involved.
  * `--force` never bypasses authorization. Touching another actor's Sheets requires an explicit config change, and results flag the actors involved.
* **Hazard reports:** structured as `{ path, line_range, kind, sheets, actors }`.
* **`SKILL.md`** teaches agents to:
  * stamp a Chapter at the start of each turn
  * dry-run every mutation
  * configure the verify hook
  * prefer Chapter- and OpGroup-level undo

---

## 8. Privacy & Data Removal

### 8.1 What Is Recorded
Sheaf records the full history of tracked files, the volatile ring, and editor drafts, all local to `.sheaf/`.

### 8.2 Secret Scanning
With `secrets.scan = true`, Sheaf warns at capture time when a Sheet adds a high-entropy token or a known key format, and offers `purge`.

### 8.3 `sheaf purge`
* **Matching:** matches are searched in every **retained projection**, every inserted-text payload, and every whole-image blob: `TextLww`/`Binary` contents, drift images, ring entries, and preserved blobs.
  * *Mapping:* a match found in a projection is mapped back through the projection's provenance to stored byte identities `(SheetId, op_index, byte_offset)`. One match can span several Sheets: S1 inserts `sec\n`, S2 appends `ret`.
  * *Redaction set:* the redaction set is the **union** of those identities plus the matched blob ranges. It is redacted wherever it is stored. Other retained states that contain only some of those bytes (`sec\n` above) change too; purge reports them.
* **Same-length redaction:** the bytes in the redaction set are replaced with filler of the **same length**. Downstream `PosOp`s therefore stay positionally valid without re-diffing.
* **Every persistent copy:** affected WAL segments, blobs, **store snapshots** (§3.8.4), **quarantined tails** (§6.1), the volatile ring, transaction-owned preserved blobs (§5.1), drafts, and the trigram index.
  * *Undecodable quarantine:* quarantined bytes that cannot be decoded enough to redact selectively are deleted only with explicit authorization (`--delete-undecodable-quarantine`); otherwise the purge refuses.
  * *Preconditions:* the store must be **settled**: no pending intent, no unconsumed observation, no repair latch, and no unresolved staging recovery artifact. Purge first drains observations. It deletes parked worktree entries only after verifying that their complete images are stored and covered by redaction. A store that cannot settle refuses the purge.
* **Publication** (a **store-generation switch**, shared with repair, §6.1):
  * *Exclusive ownership:* purge runs inside the daemon, or offline under the store's exclusive lock (`run/lock`), which the daemon also takes. It holds exclusive ownership from the **source cut** (the current `acked` boundary) until writers are rebound. No WAL batch is published during the cut.
  * *Capture during the cut:* the purge's redaction rule takes effect at the cut, before any byte is stored.
    * *Completed observations:* a Tier F release image, or an image a Tier W capture has already read, is redacted and staged in a recoverable **ingress** queue.
      * *Entries:* `.sheaf/ingress/<cut_id>-<seq>` holds a blob plus metadata. Its id is `(cut_id, seq)`. Each entry and the `ingress/` directory are fsynced before the capture source is acknowledged.
      * *Draining:* entries are drained in `seq` order into the new generation, or into the old one if the purge aborts; they are already redacted. Each becomes a capture whose transaction carries `Consume { obs: Ingress(cut_id, seq), by }`, effective at its durable `TxnCommit`. The entry file is unlinked only after that commit, then `ingress/` is fsynced.
      * *Receipts and GC:* retain each committed consumption receipt in the authoritative WAL or snapshot, and carry it through generation switches, until the entry's unlink **and directory fsync** complete. GC cannot retire the last receipt sooner. A snapshot covering the commit but preceding durable deletion therefore contains the receipt, even though the observation is no longer outstanding.
      * *Restart:* startup drains every entry whose id has no committed consumption and deletes the rest, fsyncing the directory. This remains true after snapshotting, GC, and power loss: an entry whose name reappears still has its receipt and is not captured twice.
      * Undrained ingress is source of truth (I4).
    * *Intermediate states:* Tier W states nobody read are left to the reconciliation scan after rebind.
  * *New generation contents:* `.sheaf/gen-<n>/` holds the `GENERATION` header (§6.1), a redacted store snapshot at the cut (`base_lsn`), and a fresh segment whose first record is `Purge` (secret-free) at `suffix_start_lsn = B + 1`, with $B$ the old generation's allocation bound. The new `HIGHWATER` starts with `reserved_lsn = reserved_floor ≥ suffix_start_lsn`. Its `acked` is computed from the **new encoding**, never copied, because redaction changes compressed frame lengths. The persistent redaction rules (`gen-<n>/rules`) and every referenced blob are inside the generation.
  * *Validation:* before the switch, the staged generation is opened by the normal reader: snapshot, suffix, and blob presence. Every retained mask must project to its old projection with **exactly** the redaction set's identities replaced. That is checked against the shared identity mapping, not by re-matching each output.
  * *Switch:* fsync the generation, then switch the single authoritative root pointer, `.sheaf/CURRENT`, by temp-write, fsync, rename, and dir fsync. A crash before the switch leaves the old generation authoritative, and startup deletes the staging directory. A crash after leaves the new one.
  * *Fencing:* derived state, caches, and open readers are keyed by generation id. CLI readers resolve `CURRENT` per request, and the daemon rebinds and discards old-generation caches.
  * *Completion:* old-generation files are deleted after the switch. Purge is reported complete only once no Sheaf-managed old copy remains.
  * Apart from compaction and GC, this is the only operation that rewrites history.
* **The live file:** if the secret is still in a live file, startup reconciliation would capture it again. So purge either requires `--live`, which also redacts the worktree, or registers a **persistent redaction rule** that does not itself retain the secret: a length plus a keyed hash (store-local key), matched by rolling hash over captured bytes. A pattern that can't be expressed that way (for example a regex) requires `--live`. Purge is tested with crashes across publication, a switch over a snapshot plus WAL suffix, a capture attempted during the cut, and restart plus reconciliation (§10.1 #13).
* **Exception to I1/I3:** historical projections that contain purged spans differ from the originals.

---

## 9. Implementation Roadmap

**Phase 0 — Format & decisions:** WAL record schemas, IDs, `FORMAT`, v1-store detection, golden test files.
*Exit:* format doc and round-trip golden tests.

**Phase 1 — `sheaf-core` (pure Rust, no OS dependencies):**
* diff bridge, Eg-walker replay, visibility
* transition hazards, transactions, recovery
* PathMap, compaction, re-genesis

*Exit:*
* the §10.1 invariants pass
* the micro benchmarks meet budget
* the hazard-rate study (§10.2) has set the default `conflict.policy`

**Phase 1.5 — Tier W dogfood:** `sheafd` with `WatcherBackend` (Linux inotify), plus a CLI subset (`init`, `status`, `log`, `diff`, `chapter`, `undo`, `redo`, `rewind`, `recover`, `doctor`), plus MCP read tools.
*Exit:* Sheaf's own development uses it for two weeks with zero data-loss incidents. Installed v1 binaries are replaced only at this exit (§11).

**Phase 2 — Tier F (Linux):** FUSE backend, supervisor lazy-unmount fallback, periodic backing-tree reconciliation, read tracking, OpGroups, replay of the save-pattern trace corpus.
*Exit:* the §10.3 end-to-end budgets on CI hardware.

**Phase 3 — Layer 3 completion:** Views, grep, the Git state machine, editor integrations (VS Code, Neovim) with drafts and dirty-buffer hazards, purge, agent permissions, MCP write tools.

**Phase 4 — Moonshots:**
* macOS: FSEvents Tier W, then FSKit Tier F if in-place mounting is viable
* Windows Tier W
* branch-bound Views
* semantic hazard plug-ins (tree-sitter)
* privileged passthrough mode
* zero-downtime FUSE worker restart (`sheaf-mountd`, kernel request resend)
* live watching of writes that bypass the mount

### Workspace Layout
```text
sheaf/
├── Cargo.toml
└── crates/
    ├── sheaf-core/        # ids, sheet, diff, crdt (Eg-walker/Fugue tree), hazard, txn, pathmap, compact, retention
    ├── sheaf-store/       # wal, blobs, derived state, recovery, doctor
    ├── sheaf-capture/     # CaptureBackend, watcher, fuse (phase 2), classify, catalog
    ├── sheafd/            # daemon, control socket, git state machine, indexer
    ├── sheaf-cli/
    └── sheaf-mcp/
```

### Core Dependencies
* **Core:** `imara-diff`, `roaring`, `smallvec`, `blake3`, `zstd`, `crc32c`, `serde` + `postcard` + `toml`, `regex` / `regex-syntax`
* **Store:** `redb` (derived state)
* **Capture:** `ignore` (gitignore semantics), `inotify`, `fuser` (Phase 2)
* **Dev:** `proptest`, `criterion`

---

## 10. Verification

### 10.1 Mandatory `proptest` Invariants
1. **Detector conformance:** the §3.6 detector matches a brute-force O(n²) oracle of the *same definitions*. This checks the implementation against the definitions, not semantic safety (§10.2 covers that).
2. **Undo/redo round-trip:** `redo(S, undo(S, M))` produces bytes bit-identical to `M`.
3. **Commutativity:** for hazard-free transitions on disjoint gaps, `undo(S_a) → undo(S_b) == undo(S_b) → undo(S_a)`.
4. **Post-undo edit + redo:** no silent byte loss. `ConcurrentOverlap` fires exactly when the regions share a gap.
5. **Rewind exactness:** after arbitrary interleaved undos, redos, and edits, `rewind(ref)` reproduces both the bytes and the PathMap at `ref`. A tracked-source rename over a tracked destination preserves the destination FileId, and undo/redo of its transaction restores/reapplies both files; test this separately from a temp-swap.
6. **Compaction equivalence:** under preconditions (a)–(e), (g), (h), every mask that contains all of $R$ or none of it and no Sheet concurrent with $R$ (retained masks, stored `parents`, and every other such mask) projects bit-identically before and after `compact(R)`, with the same identity sequence. The review counterexample of §3.8.1 (d) is a fixed regression case.
7. **Multi-actor stale writes:** 4 simulated sessions with stale reads. No non-overlapping edit is lost, and overlaps follow `stale_write` policy exactly. Writes whose anchors or delete targets are no longer live (the stale-base predicate) are never auto-merged, nor are writes from ambiguous reads. Reapplying an overwritten effect against a later conflicting edit refuses before any sequential Sheet is created; unknown-base saves expose pre-save images without claiming an intervening delta.
8. **Replay determinism and restriction consistency:** checkpoint + tail == genesis replay, and every rebuild of derived state equals the original. Replaying only a causally closed subgraph projects identically to a full replay. Adding Sheets from another View never changes a View's projection.
9. **Diff round-trip:** `apply(diff(a, b), a) == b`, with multi-byte UTF-8 and CRLF fuzzing.
10. **Fugue differential:** concurrent-insert orderings match a reference implementation (the paper's reference code, Loro, or diamond-types).
11. **Crash recovery:** a fault-injecting filesystem abstraction kills the process at every WAL, blob, and materialization step, and drops unsynced writes. It covers:
    * process death followed by power loss (a rename made but not dir-fsynced before recovery commits)
    * a crash after every exchange, with both names inspected on recovery, and retry exhaustion followed by restart
    * a concurrent save between preflight and exchange, and a second save before swap-back
    * both directions of directory ↔ file replacement, a create under a new directory, and a spelling-only rename
    * a crash between the segment fsync and the `HIGHWATER` update, and across segment rollover
    * process death then power loss around adoption of unacknowledged frames, and around a blob in a newly created fanout directory
    * corruption of the newest watermark slot together with loss of a whole acknowledged frame (must fail closed), and a crash at every repair step
    * a racing save of the same bytes with a different executable bit, a create meeting an existing subtree, and a displaced unexpected subtree
    * repair after an acknowledged intent's exchange but before its `Drift`, with the intent batch damaged: preserve the slot even without its path mapping
    * removal restored by no-replace move to an absent path, and recreation immediately before restoration

    I1, I2, and I5 must hold after recovery, and every user image that was ever displaced must be recoverable.
12. **Re-genesis:** every protected state mask, and the prepare mask of every surviving Sheet, projects and resolves identically before and after re-genesis. That is the right scope: an arbitrary mask containing $H$ may name Sheets that re-genesis drops. Ordinary sequential history yields a non-empty $H$, and the refusals of §3.8.3 each have a regression case.
13. **Purge:** downstream projections stay positionally valid; a cross-Sheet match (S1 `sec\n`, S2 `ret`, both masks retained) redacts the shared identities in both projections; a store scan finds none of the purged bytes in any generation, snapshot, quarantine, or preserved blob; a crash at every publication step leaves exactly one complete generation authoritative; a capture attempted during the cut is neither lost nor published to the old generation, and ingress survives crashes on both sides of its commit and removal without duplication, including consumption → snapshot → GC → power loss before directory-fsynced unlink; restart and reconciliation do not re-capture the secret.
14. **PathMap chains:** every accepted transition leaves each FileId with one unbroken ON DirOp chain, and `PathDependency` fires on every transition that would not.
15. **Conflict Sheets:** a conflict is reported open exactly when a marker node from its conflict Sheet is visible, across partial resolutions, undo of the resolution, and undo of the conflict Sheet.
16. **Git attribution:** an index-only command ends its episode without a reflog entry. An unintegrated editor save to the same path during `git add`, including a save equal to the final index entry, stays uncertain and outside the actionable Git OpGroup by default.

### 10.2 Corpora & Measurement
* **Save-pattern traces:** one per tool and version in §4.5, replayed against both tiers.
* **Git scenario matrix:**
  * commit and amend
  * checkout
  * pull (fast-forward, merge, rebase)
  * `rebase -i` paused, with edits made during the pause
  * `reset --hard`
  * stash push/pop
  * bisect
  * cherry-pick with a conflict
  * a linked worktree
* **Hazard-rate study:**
  * *Corpus:* recorded human and agent sessions, including format-on-save and whole-file agent rewrites.
  * *Measurements:* fire rate per undo for each policy, and precision against the verify-hook outcome.
  * *Use:* this sets the default policy at Phase 1 exit.
* **Coverage:** ≥ 95% of lines for `sheaf-core` and `sheaf-store`, which are pure logic and testable without mocks. `sheaf-capture`, `sheafd`, and the front ends have no line threshold. They are gated by the trace corpus, the Git matrix, crash injection, and the perf gate. This replaces v1's repo-wide 95% rule at cutover.

### 10.3 Benchmarks
Budgets bind on the CI runner. They are kept in a checked-in budget file, enforced by a CI gate, and may only be tightened unless a widening is justified in the commit.

**Micro** (gate for Phase 1 exit):
* **Typical file** (500 lines, 200 Sheets): undo transition including hazard check **< 1 ms** warm.
* **Large file** (5,000 lines, 2,000 Sheets): **< 10 ms** cold (checkpoint + ≤ 256 Sheets).
* **Diff + Sheet append** (5,000 lines, 10 changed): **< 500 µs**, excluding fsync. Durable-commit latency is reported separately, per filesystem.
* **Trigram recall** (5,000 files, 50,000 Sheets): **< 20 ms** **[aspirational]**.

**End-to-end** (gate for making Tier F a default; ratio vs. the same workload without Sheaf) **[aspirational]**:
* `git status`, 100k-file repo: **≤ 1.3×**
* `rg` over the repo: **≤ 1.3×**
* `cargo build` (incremental and clean), mid-size workspace: **≤ 1.1×**
* rust-analyzer initial index: **≤ 1.2×**
* `git checkout` touching 10k files: capture complete **≤ 5 s** after Git exits
* Chapter undo across 300 files, including materialization: **< 2 s**
* Daemon RSS idle with 100k tracked files: **≤ 200 MB**
* Store growth per 8 h agent session: reported, no budget until measured

#### Empirical Dogfooding Snapshot (Single Day, 2026-12-13)
Observed on an active Tier F (`fuse.sheaf` on ext4, no reflinks) multi-agent Rust workspace (`fgf5`, 581 watched files, ~20.5 MiB initial import) over a single ~10.1 h day of View-based subagent cherry-picking (20 Views spawned, 19 dropped, 1 active; 18 Chapters; 3,271 WAL records; 966 Sheets — 516 import + 450 post-import including 261 `text_ops` delta Sheets with 8,420 ops and 9 unignored QEMU `.core` dumps totaling 169.0 MiB raw; 945 DirOps):

| Component | On-Disk (`du -sh`) | Logical (`du -sb`) | Notes |
| :--- | ---: | ---: | :--- |
| `.sheaf/gen-1/blobs/` | 7.1 MiB | 4.01 MiB | 895 zstd-compressed blobs (includes the 20.5 MiB import + 169.0 MiB raw `.core` dumps; ~190 MiB total captured) |
| `.sheaf/gen-1/wal/` | 484 KiB | 473 KiB | Single segment (`0000000000000000.log`), 3,271 records (~148 B/record) |
| `.sheaf/volatile/ring/` | 56 KiB | 47 KiB | 1 retained ignored file |
| **Persistent store subtotal** | **~7.6 MiB** | **~4.5 MiB** | What remains once active Views are dropped |
| `.sheaf/views/<active>/` | 25 MiB | 22.4 MiB | Full worktree copy on ext4 (no reflinks); drives the ~32.6 MiB total `.sheaf/` footprint while a View is open |
| **Total `.sheaf/` (1 active View)** | **~32.6 MiB** | **~26.7 MiB** | Single-day sample only; not yet a multi-week growth baseline |

* **Daemon RSS (Tier F):** On Day 1 (before PR #14 / #21 / #22), `sheafd` reached 248–363 MiB RSS (473 MiB HWM). After the inode-table, arena, fd-cache, and log-rotation optimization passes (PR #14 + #21 + #22), mid-build Tier F traffic sits comfortably below the 200 MB budget:

| Metric | Day 1 Baseline | After PR #14 | Post-PR #14 + #21 + #22 (mid-build) |
| :--- | :--- | :--- | :--- |
| RSS | 248–363 MiB | 129–158 MiB | **82.9 MiB (76.6 MiB PSS)** |
| Peak HWM | 473 MiB | 172 MiB | **151.4 MiB** |
| Largest mmap (`inodes`) | 160 MiB (6 arenas) | 98.25 MiB | **25.1 MiB (~4× smaller)** |
| `[heap]` + thread arena | 76.6 MiB + 160 MiB | 31.0 MiB + 25.4 MiB | **29.1 MiB + 11.4 MiB** |
| Open FDs | 663 | 1,329 | **322 (`DIR_FD_CACHE_MAX=256` + active handles)** |
| `sheafd.log` | 5 KiB | 70 MiB (333k lines) | **865 B** (rotated to `sheafd.log.1`) |
| `sheaf_v2_doctor` | `clean: true` (3 `.sheaf-txn-*`) | `clean: true` (0 leftovers) | **`clean: true` (0 leftovers, 4,439 records)** |

---

## 11. Relationship to Sheaf v1

* **Greenfield:** no code reuse. The v1 store (Loro-based) is incompatible.
* **No migration in v2.0:**
  * A v1 store is detected as `.sheaf/config.toml` without `.sheaf/FORMAT`. v2 refuses to use it and prints instructions.
  * `sheaf init --archive-legacy` renames it to `.sheaf-v1/`, untouched and still readable by v1 binaries.
* **Binaries and service:**
  * v2 reuses the binary names (`sheaf`, `sheafd`, `sheaf-mcp`) and the `sheafd.service` unit, and the installer replaces all of them together.
  * The control socket uses a versioned handshake, so a mixed v1/v2 install fails loudly instead of misbehaving.
  * MCP tool schemas are versioned.
* **Vocabulary cutover (no aliases):**

| v1 | v2 |
| :--- | :--- |
| `checkpoint` | `chapter` |
| `restore` | `rewind` |
| `branch` | `branch` (kept) |
| `worktree add` | `view spawn` (a linked Git worktree by default) |
| `merge` | `view apply` |
| `squash -- <git args>` (commit) | `commit -- <git args>` |
| (none) | `compact` (Sheet compaction; deliberately **not** named `squash`, to avoid a silent change of meaning) |

  Docs, skills, and `AGENTS.md` are updated at the Phase 1.5 cutover.
* **Bootstrapping:** v2 development stays protected by the installed v1 binaries until the Phase 1.5 exit. Do not install v2 over v1 before then.
* **v1 lessons carried forward as requirements:**
  * pending-restore intent log → transactions and recovery (§3.9)
  * `doctor` integrity sweep (§6.1)
  * volatile classification and recovery ring (§4.3)
  * editor buffer capture and native undo fall-through (§4.8)
  * auto-named divergent tips → Branches (§5.1)
  * write-gated MCP server (§7)
  * commit frames (§5.4)
  * perf-gate ratchet (§10.3)
  * daemon preload, keepalive, and idle store unload (`sheafd` must load stores on demand and unload idle ones; RSS budget in §10.3)

---

## 12. Open Questions

1. ~~Right-sibling ordering under the known-node placement rule (§3.4).~~ **Resolved:** *The Art of the Fugue* (arXiv 2305.00583, Algorithm 1) orders both left and right siblings ascending by id; only FugueMax reverses right siblings. Two independent implementations (`sheaf-core` tree and `sheaf-oracle`) confirmed this and agree byte for byte.
2. The capability required to register `FUSE_PASSTHROUGH` backing files (§4.2) **[verify]**.
3. Kernel resend of in-flight FUSE requests for the Phase 4 worker hot-restart (§4.2) **[verify]**.
4. The mechanism for live bypass-write watching: `/proc/self/fd` magic-link paths vs. a private mount namespace (§4.2) **[verify]**.
5. macFUSE FSKit: mount-location restrictions, caller-PID availability, and when the FUSE notification API arrives (§4.2, §4.6, §4.7) **[verify]**.
6. Whether daemon writes through the backing dirfd emit fsnotify events on the mount (§4.7) **[verify]**.
7. Git's behavior on a stub gitfile inside a View, and which main-tree tools ignore `.gitignore` (§5.2) **[verify]**.
8. ~~Whether guard (f) can be dropped.~~ **Resolved: dropped** (§3.8.1). It depends on Pure Fugue, the insert-first origin-preserving payload, and (h) Contiguous. The evidence is the gap-local forest argument plus 20,007 compaction and 20,004 re-genesis cases where (f) was the only refusal, with zero violations. Compaction and re-genesis keep the future-merge caveat under (d).
9. The default `conflict.policy` (§3.6.2); decided by the §10.2 study.
10. Availability of unprivileged user namespaces for `view exec` on target distributions (§5.2) **[verify]**.
11. Stability of reflog message prefixes across Git versions (§5.4) **[verify]**.
