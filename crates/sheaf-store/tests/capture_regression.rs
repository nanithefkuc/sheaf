//! Captures record bytes a tool has already written (§3.3, §4.4): they must
//! commit against the worktree as it is, emit no worktree writes, and never
//! stage full-file copies for positional edits.

use std::path::Path;
use std::sync::Arc;

use sheaf_core::dirop::RelPath;
use sheaf_core::timeline::DEFAULT_FILE_MODE;
use sheaf_store::fs::{Fs, RealFs};
use sheaf_store::store::Store;

fn blob_count(blobs: &Path) -> usize {
    std::fs::read_dir(blobs)
        .expect("blob root exists")
        .map(|shard| shard.expect("readable shard").path())
        .filter(|shard| shard.is_dir())
        .map(|shard| std::fs::read_dir(shard).expect("readable shard").count())
        .sum()
}

#[test]
fn repeated_saves_commit_without_writes_or_full_copies() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let fs: Arc<dyn Fs> = Arc::new(RealFs);
    let mut store = Store::init(fs, tmp.path()).expect("store initializes");
    let path = RelPath::new("big.txt").expect("valid path");

    // ~80 KB of high-entropy lines so compression cannot hide full copies.
    let mut text = String::new();
    let mut x: u64 = 1;
    for i in 0..3000 {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        text.push_str(&format!("line {i} {x:016x}\n"));
    }

    for round in 0..21 {
        if round > 0 {
            let from = format!("line {} ", round * 7);
            let to = format!("LINE {} ", round * 7);
            text = text.replacen(&from, &to, 1);
        }
        // The tool writes first; Sheaf records what is already on disk.
        std::fs::write(tmp.path().join("big.txt"), &text).expect("tool writes");
        let planned = store
            .timeline()
            .plan_capture(
                0,
                &path,
                text.as_bytes(),
                false,
                DEFAULT_FILE_MODE,
                1,
                None,
                None,
                &store.plan_ctx().with_actor(1),
            )
            .expect("capture plans");
        assert!(
            planned.plan.writes.is_empty(),
            "round {round}: a capture must not write the worktree"
        );
        store
            .commit(planned)
            .expect("capture commits against the written file");
    }

    assert_eq!(
        blob_count(&store.gen_dir().join("blobs")),
        1,
        "only the first capture's Whole blob may be stored; TextOps saves add none"
    );
    assert_eq!(
        std::fs::read(tmp.path().join("big.txt")).expect("file readable"),
        text.as_bytes(),
        "captures never modify the worktree"
    );
}
