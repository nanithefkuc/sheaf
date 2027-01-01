"""Sheaf v2 Phase 1.5 / Phase 2 isolated end-to-end trace & performance tooling.

Scope of this package (tooling worker owns ``scripts/**``):

* ``harness``   — binary discovery, isolated temp repos, daemon lifecycle, the
  frozen v2 control-socket protocol client, CLI invocation, ``strace``
  recording, FUSE availability probing, PID-identity helpers, and result
  reporting.
* ``trace``     — the end-to-end trace driver. Drives the *staged* ``sheaf`` /
  ``sheafd`` binaries over a throwaway repository and exercises the §4.5
  save-pattern catalog (in-place truncate/write, temp+rename, backup rename,
  probe/litter, delete/recreate, rename-new & overwrite, symlink/exec-bit,
  long-lived writer/mmap), plus crash and watchdog scenarios and an *optional*
  FUSE mount that is only ever reported as passing when it really mounted.
* ``synthetic`` — loaders/validators for the deterministic, explicitly-labeled
  synthetic syscall-sequence fixtures under ``scripts/fixtures/synthetic``.

Hard guarantees enforced here, independent of the driver:

* The live development tree and the installed v1 store are never touched. Every
  destructive operation runs against a fresh ``tempfile`` directory. A guard
  refuses any root that resolves inside this repository's own ``.sheaf/``.
* Nothing is ever fabricated. A missing binary, a missing external tool, or an
  unusable FUSE environment is reported with an explicit *unavailable* status
  and a non-zero exit — never as a silent pass and never as a synthetic "ok".
* Recorded syscall traces are only written when ``strace`` is actually present;
  otherwise the run says so. Fixtures that are not recordings are labeled
  ``synthetic`` in their metadata.

The CLI/protocol surface this package targets is the frozen contract in
``/tmp/sheaf-phase15-phase2/contract.md`` (design §6.2, §11):

* ``sheaf`` subcommands: ``init status log diff chapter undo redo rewind
  recover doctor up down`` plus ``--json``.
* ``sheafd run --root ROOT --backend watcher`` and
  ``sheafd watchdog --root ROOT --pid PID``.
* Control socket ``.sheaf/run/control-v2.sock``, newline-delimited JSON,
  ``PROTOCOL_VERSION = 2``, bounded 16 MiB frames, 10 s deadlines, strict
  version check, no v1/v2 fallback.

This module performs no compilation, no mounting, and no git mutation itself;
it only *drives* already-built staged binaries when a driver asks it to.
"""

from __future__ import annotations

__all__ = ["harness", "trace", "synthetic"]
__version__ = "0.1.0"
