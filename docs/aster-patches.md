# Aster patch ledger: iroh-docs

This repository is Aster's fork of [n0-computer/iroh-docs](https://github.com/n0-computer/iroh-docs). Aster carries the patches listed below on top of upstream releases. Upstream maintainers are welcome to incorporate any of them, in whole or in part, at their discretion.

## Branch and tag model

- `main` is upstream `main` plus one commit: the Aster README preamble and this ledger. Nothing is built from `main`. It is refreshed with `git merge upstream/main` and is never reset or force-pushed. Ledger edits are commits on `main`, never on `upgrade/*`.
- `upgrade/<repo>-v<upstream version>` (for example `upgrade/iroh-v1.4.0`, `upgrade/iroh-blobs-v0.103.1`) is the patched integration line: the upstream release plus the patches in this ledger. A new upstream base always gets a new branch, cut from the upstream release tag; Aster-only fixes and re-pins append to the current branch. Per-minor names (`upgrade/iroh-blobs-v0.103`, `upgrade/salvo-v1.0`, …) are historical. Consumers pin commits on it. Published `upgrade/*` branches and tags are never rewritten; a failed attempt is superseded by new commits and a new version.
- Topic branches carry one change each, are named for the change (for example `feat/read-into`, `security/plumtree-bounds`), are based on the upstream release tag (or, for a patch that builds on another, on that prerequisite patch's commit, which its row names), and are cherry-picked with `git cherry-pick -x` onto the upgrade branch, so every upgrade-branch commit names its source. A topic branch a row names is not rewritten; re-cutting it onto a new upstream base takes a versioned name, `<topic>-v<upstream version>`.
- Version: up to 0.101.10, the upstream version or the next option E version (`1000 * (upstream_patch + 1) + n`). Since 0.101.1011 (option E, `fork-pin-upgrade-runbook.md` in the Aster repository): `major.minor.P` with `P = 1000 * (upstream_patch + 1) + n`, where `n` (1 to 999) counts our patch releases on that upstream version; on upstream `v0.101.0` that is `0.101.1000 + n`, and the 11th release (ten were published as 0.101.1 to 0.101.10) is 0.101.1011. A re-pin without a code change keeps the version and takes the tag suffix `-p<n>`.
- Tags: `aster-<repo>-v<published version>` (re-pins `aster-<repo>-v<published version>-p<n>`), created only after the Aster consumer trial passes against those exact commits, because tags cannot be moved.
- The fork manifest is `iroh-fork-manifest.toml` in the Aster repository (the only copy).
- Aster does not submit patches upstream; upstream maintainers are welcome to take any patch here.

Historical and current tag schemes in this repository:

- `aster-iroh-docs-v<version>`, for example `aster-iroh-docs-v0.99.0`, `aster-iroh-docs-v0.100.0`, `aster-iroh-docs-v0.101.7`.
- `aster-iroh-docs-v<version>-p<n>`, a later commit at the same crate version: `aster-iroh-docs-v0.100.0-p1` (added the content-ready patch, row 10), `-v0.100.0-p2`, `-v0.101.0-p1`, `-v0.101.5-p1`, `-v0.101.5-p2`, `-v0.101.7-p1`, `-v0.101.10-p1` and `-v0.101.10-p2` (patch-block re-pins with no source change). `aster-iroh-docs-v0.101.1020-p1` (2026-11-04) is the same kind: a re-pin to the stripped-message line — #117's cherry-pick body dropped an upstream reviewer comment naming Claude Code — with trees identical to the published 0.101.1020. `aster-iroh-docs-v0.101.1019-p1` (2026-11-04) was created in error: it marks a code change, which the rule reserves for a version bump. It is superseded by 0.101.1020 and left in place (tags are immutable).

## Current release

| Field | Value |
|---|---|
| Upstream base | `v0.101.0` |
| Integration branch | `upgrade/iroh-docs-v0.101` (a historical per-minor name; the next upstream base gets `upgrade/iroh-docs-v<upstream version>`) |
| Tag | `aster-iroh-docs-v0.101.1039-p5` (previous pin `aster-iroh-docs-v0.101.1039-p4`) |
| Pinned commit | `c15b7c44310d65cade0712d71318b157431f8ed5` |
| Crate version | 0.101.1039 (workspace spec `iroh-docs = "0.101.1039"`) |
| Source repository | `https://forge.emrul.dev/Aster/iroh-docs.git` |

The fork's own `[patch.crates-io]` (row 9, last re-pinned in 0.101.1037) pins iroh `b010df8a65` (1.5.1001, `aster-iroh-v1.5.1001`), noq `819373faf` (1.5.1001, `aster-noq-v1.5.1001`), iroh-blobs `ed663eaf` (0.105.1001, `aster-iroh-blobs-v0.105.1001`), iroh-gossip `a7a8c52b` (0.103.1001, `aster-iroh-gossip-v0.103.1001`) and iroh-util `e83da6f8` (0.7.1001, `aster-iroh-util-v0.7.1001-p2`). The upstream base stays `v0.101.0`: no newer iroh-docs release. iroh-docs moved to irpc 1.0 in 0.101.1037 (one irpc in the graph, shared with iroh-blobs 0.105). (Ledger drift fixed in this edit: the bootstrap pin line named `34b90850`, the 0.101.1035-p1 pin, although `d5b773dc` (0.101.1036) was current.)

**Re-pin 2026-11-24 (`aster-iroh-docs-v0.101.1037-p1`, `716d8317`), supersedes the iroh pin above:** the fork's `[patch.crates-io]` and lock name iroh `b0fac795ec` (Aster iroh 1.5.1002, tag `aster-iroh-v1.5.1002`). iroh 1.5.1002 differs from 1.5.1001 only in manifests: iroh now requires the iroh-relay it ships (iroh ledger row `relay-requirement`). No version change; noq unchanged. Its iroh-blobs, iroh-gossip and iroh-util pins stay `ed663eaf`, `a7a8c52b` and `e83da6f8`: their re-pins (`da0a972e`, `c94c9f07`, `489f339d`) change only those forks' own `[patch.crates-io]`, which Cargo ignores for dependencies, so the code built is the same. Aster's `fork_compat` ran the suite on it: 0 failed.

**Re-pin 2026-12-03 (`aster-iroh-docs-v0.101.1038-p4`, `6fd3b49e`), supersedes the pin above:** the fork's `[patch.crates-io]` and lock name iroh `cedd2e0f` (Aster iroh 1.5.1003, tag `aster-iroh-v1.5.1003`), noq `1c5f80cf` (Aster noq 1.5.1002, tag `aster-noq-v1.5.1002`), iroh-blobs `0d205eaa`, iroh-gossip `61ad7b18` and iroh-util `c287ae35` — the ring-removal wave (defaults on aws-lc-rs). No version change; no source change. `fork_compat` green on it (no crates.io iroh or noq copies in the lock).

**Re-pin 2026-12-05 (`aster-iroh-docs-v0.101.1039-p1`, `f8f2e1eea1`), supersedes the pin above:** the patch block and lock name Iroh 1.6.1001 (`354306a447`) and Noq 1.6.1001 (`1f3a09c4a`), with the matching iroh-util, iroh-gossip and iroh-blobs. The crate version and published source are unchanged. The locked all-features suite passed on macOS 15.5.

**Re-pin 2026-12-10 (`aster-iroh-docs-v0.101.1039-p2`, `f7c32ad813`), supersedes the pin above:** the branch updates the patch block and lock for the post-quantum key-exchange wave. It uses Iroh 1.6.1002 (`5cef492d14`), Noq 1.6.1002 (`ce683fc17`), iroh-util `1aa8e5b386` (`-p9`), iroh-gossip `769cc3379d` (`-p7`) and iroh-blobs `ad43b7378b` (`-p2`). The crate version and published source are unchanged.

**Re-pin 2026-12-14 (`aster-iroh-docs-v0.101.1039-p3`, `21cbfe9197`), supersedes the pin above:** the branch updates the patch block and lock for the iroh 1.7 wave. It uses Iroh 1.7.1001 (`a07353c118`) and Noq 1.7.1001 (`048b53eef1`), iroh-util `9a318b9397` (`-p10`), iroh-gossip `d96c16db31` (`-p8`) and iroh-blobs `5cb2fa83a3` (`-p3`). The crate version and published source are unchanged. The suite passed (219 passed, 0 failed).

**Re-pin 2026-12-14 (`aster-iroh-docs-v0.101.1039-p4`, `3d77ea64e7`), supersedes the pin above:** the branch updates the patch block and lock for the Noq 1.7.1002 release. It uses Iroh 1.7.1001-p1 (`74f41d088a`) and Noq 1.7.1002 (`7f499557a`), iroh-util 0e701b4f71 (`-p11`), iroh-gossip 6852c92812 (`-p9`) and iroh-blobs cae5466dda (`-p4`). The crate version and published source are unchanged. The suite passed (`cargo test --locked --all-features`: 219 passed, 0 failed).

**Current re-pin (2026-12-15, `aster-iroh-docs-v0.101.1039-p5`, `c15b7c4431`).** The branch updates the patch block and lock for the Noq 1.7.1003 release. It uses Iroh 1.7.1001-p2 (`e0ee9db02f`) and Noq 1.7.1003 (`71a6469cd`), iroh-util 3fe52ea014 (`-p12`), iroh-gossip c201a20ff3 (`-p10`) and iroh-blobs 0e7faf8fc1 (`-p5`). The crate version and published source are unchanged. The suite passed (`cargo test --locked --all-features`: `cargo test --locked --all-features`: 219 passed, 0 failed, 6 ignored).

Bootstrap pin line for source-tree builds (consumers install a versioned Aster SDK release instead and must not copy this):

```toml
iroh-docs = { git = "https://forge.emrul.dev/Aster/iroh-docs.git", rev = "c15b7c44310d65cade0712d71318b157431f8ed5" }
```

iroh-docs is the fork that exercises all the others together (iroh, noq, iroh-blobs, iroh-gossip, iroh-util). Its suite runs whenever any of them is re-pinned; see "Porting to a new upstream release".

## Patches

Row numbers are stable patch ids shared across Aster's iroh-family forks (iroh, iroh-blobs, iroh-docs, iroh-gossip, iroh-util, noq), so a commit message that says "row 16" resolves here.

Most topic branches from the 0.100 line are stacked on each other rather than based on the upstream tag: `fix/large-namespace-initial-sync` carries rows 12 and 13 on top of row 11; `fix/bounded-sync-redrive` carries row 14 on top of that; `fix/batched-content-download-scheduling` carries row 15 on top of that.

| Id | Topic branch | What | Why / what in Aster depends on it | Commits (topic / upgrade) | Status | Conflict or porting notes |
|---|---|---|---|---|---|---|
| 9 | none recorded (original commit `81f3461`) | `[patch.crates-io]` block pointing the iroh/noq crates (and since 0.101.5-p2 also iroh-blobs, iroh-gossip, iroh-util) at the Aster forks. File: `Cargo.toml`. | Keeps the docs sync tests and standalone builds on the same endpoint/base/noq fork stack as Aster. | `81f3461` (original); rc.1 copy `7efdff0`; re-pinned since (see History), latest `c5dda393` and `03c44cd4` (0.101.10-p1), `22bb6668` (0.101.10-p2), `c4cfc63`, `ab3d1cf` and `e400fb0` (0.101.1019), `c710ed8` and `8ad3a7c` (0.101.1034; topic `chore/blobs-0.104-gossip-0.102` `378ba2e`, `5ed4cc2`), `34b90850` (0.101.1035-p1); `013ef4623` on `upgrade/iroh-docs-v0.101` (iroh/noq 1.5.1001, iroh-blobs `ed663eaf`, iroh-gossip `a7a8c52b`, iroh-util `e83da6f8`; with the 0.101.1037 version and lock) | carried | Low conflict risk. Pin explicit fork revs or tags; drop stale `pre.6` wording. |
| 10 | none recorded | Emits `ContentReady` immediately when `start_download` sees `BlobStatus::Complete`, instead of silently returning. Files: `src/engine/live.rs`, `tests/sync.rs`. | portal-sync waits for `LiveEvent::ContentReady` to mark remotely advertised CAS content usable/retryable, even when the blob was preloaded through another path. | `4ae3eaf` (released in `aster-iroh-docs-v0.100.0-p1`) | carried | Medium conflict risk around `LiveActor::start_download`, `on_download_ready` and content-ready propagation. Preserve the regression: the receiver preloads the blob, imports the doc, receives `InsertRemote { content_status: Complete }`, and still gets an explicit `ContentReady` (`sync_emits_content_ready_for_already_local_content`). |
| 11 | `fix/sync-redrive-missing-content-after-resync` | After a successful sync round, scans local doc entries matching the download policy and re-queues missing content downloads from the synced peer before emitting `PendingContentReady`. Files: `src/engine/live.rs`, `tests/sync.rs`. | portal-sync recovers from "entry replicated, content blob missing" after a peer reconnects or stabilises; repeated `start_sync` calls fetch content that was unavailable at the original insert. | `2c8ab9b` | carried | Medium conflict risk around `LiveActor::on_sync_finished`, `start_download` and `PendingContentReady` ordering. Preserve the regression: an entry arrives with `ContentStatus::Missing`, the provider later stores the blob, a re-sync receives no new entries, and the receiver still gets `ContentReady` plus the blob (`sync_redrives_known_missing_content_after_resync`; see row 20). |
| 12 | `fix/large-namespace-initial-sync` (tip `14107686520394f1df0ffe08cb45c9ec7a229221`) | Adds a collected `Doc::get_many_vec` query path and protocol request, avoiding the streaming query channel drain path for large full-namespace snapshots. Files: `src/actor.rs`, `src/api.rs`, `src/api/actor.rs`, `src/api/protocol.rs`, `tests/sync.rs`. | Aster core uses `Doc::get_many_vec` for `query_key_exact`, `query_latest_exact`, `query_key_prefix` and `query_latest_prefix`; portal-sync uses those during Tree snapshots. | `e1f9340` | carried | Medium conflict risk around the docs query RPC plumbing. Preserve the large read-import, peer-initiated sync regression where a namespace with many content-bearing entries can be queried to completion after sync. |
| 13 | `fix/large-namespace-initial-sync` | Makes docs subscription channels non-backpressuring (unbounded event channels for replica/live subscriptions), so a slow subscriber cannot block the sync actor during large insert bursts. File: `src/engine.rs`. | portal-sync owns a dedicated manifest-event watcher, but event fan-out must still not backpressure iroh-docs sync/query progress for large namespaces. | `1410768` | carried | Medium conflict risk around subscription/channel plumbing. If upstream changes event fan-out, preserve the invariant: a stalled or slow subscriber cannot block sync actor progress. Row 18 completes it. |
| 14 | `fix/bounded-sync-redrive` (tip `027467daa2e29cf18b68e074ab07289b9f45ee22`) | Bounds `redrive_missing_content_for_peer` to hashes already tracked as missing for that namespace, instead of scanning every local entry after each successful sync. File: `src/engine/live.rs`. | Keeps row 11's reconnect recovery without O(namespace entries) CPU and blob-status work during portal-sync large-namespace progress. | `027467d` | carried | Medium conflict risk around missing-content tracking, download scheduling and `on_download_ready`. Preserve namespace-scoped missing state, clear it on successful content completion, and emit `ContentReady` for every namespace waiting on the completed hash. Test: `missing_hashes_are_tracked_per_namespace`. |
| 15 | `fix/batched-content-download-scheduling` (tip `de983790c850a4406416697d29d948f78b6210fa`) | Drains up to 1024 ready replica events per live-actor tick, groups content download candidates by hash, uses `Blobs::status_many` (iroh-blobs fork row 7), and starts at most one downloader per missing hash. Also separates per-hash `ContentReady` from namespace-wide `PendingContentReady` when downloads run concurrently, and fixes queued-hash bookkeeping. Files: `Cargo.toml`, `Cargo.lock`, `src/engine/live.rs`. | Reduces per-entry blob-status actor round trips during large RemoteInsert bursts without changing portal-cas data layout. | `de98379` | carried | Medium conflict risk around `on_replica_event`, redrive, neighbour content-ready handling, queued hashes and content-ready ordering. Preserve `test_download_policies`: concurrent downloads in one namespace emit `ContentReady` for each completed hash, while `PendingContentReady` waits for the namespace queue to drain. Requires the iroh-blobs fork's `status_many`. |
| 16 | `fix/syncfinish` (tip `cabe333b20`, based on `v0.101.0`) | Queues one follow-up reconciliation when a `NewNeighbor` sync request races an already-running sync, matching the existing `SyncReport` behaviour. File: `src/engine/state.rs`. | Prevents portal-sync's startup `DirectJoin` from consuming the only reconciliation opportunity before gossip is ready, which could leave a post-join publish absent indefinitely. | `cabe333b20` / `6d13844`; released as 0.101.1 at `6c011608` | carried | Low conflict risk in the per-peer sync state machine. Preserve the regression that `NewNeighbor` during `DirectJoin` sets `resync_requested`; keep it separate from any future `Event::Lagged` anti-entropy behaviour. Upstream audit 2026-08-14: `upstream/main` at `ad80e691`, `PeerState::start_connect` still queues only `SyncReport`, so not applied upstream; re-audit before each port. Row 16 changed the observable event sequence; port rows 20 and 22 with it. |
| 18 | `fix/replica-event-backpressure` (tip `2761364d`) | Makes the live actor's own replica-event channel unbounded. `Subscribers::send` delivers into it with a blocking `tx.send(..).await` executed inside the sync actor, so bounding it means a lagging subscriber stops the single actor servicing replica requests. File: `src/engine/live.rs`. | Completes row 13, which established this invariant for the subscription channels and missed this sibling. portal-sync's shape (one large granted Tree syncing beside a small policy namespace) is exactly the burst that overran the bound. Closes portal-sync's OI-015. | `2761364d` / `905d4bc`; released in 0.101.3 | carried | Low conflict risk (one channel constructor). Preserve the invariant, not the line: bound work per tick via `MAX_REPLICA_EVENT_BATCH`, never the channel's capacity. Regression: `sync_large_read_import_after_peer_initiated_race` stalls at exactly 1027 of 2000 events when the channel is bounded. |
| 19 | `fix/capability-downgrade` (tip `d47957a`) | Adds `DocsApi::retire_write_authority(doc_id)`, narrowing a namespace's stored capability from Write to Read without deleting entries, refusing with an outstanding-reference count while handles remain, and reporting the capability kind now stored rather than the one requested. Files: `src/actor.rs`, `src/api.rs`, `src/api/actor.rs`, `src/api/protocol.rs`, `src/store/fs.rs`, `src/sync.rs`, `tests/sync.rs`. | Aster exposes it as `Docs::retire_local_write_authority`; portal-sync needs a non-destructive Write-to-Read transition for its grant lifecycle, and neither importing Read (capability merge only upgrades) nor dropping the document (loses entries) provides one. | `d47957a` / `5976751`; released in 0.101.3 | carried | Medium conflict risk in the replica open/capability path. Preserve all three properties together: entries survive, the narrowed capability is durable across restart, and a later write import widens again. This is local authority retirement, not cryptographic revocation: a peer holding the namespace secret can still write. |
| 20 | none, deliberately (integration branch only) | Replaces the exact-completion multiset in `sync_redrives_known_missing_content_after_resync` with a semantic event collector. Phase 1 requires a neighbour, the missing-content entry, at least one successful completion and a drain, tolerating further completions in any position rather than consuming a single-use slot. Phase 2 is an ordered state machine (completion, then the expected content, then the drain) in which a drain seen before the content belongs to the previous cycle and resets the wait. Failed completions, completions from another peer and unrelated events remain errors. File: `tests/sync.rs`. | Row 16 changed the observable event sequence; this test, written two months earlier, asserted an exact event set with an origin-blind matcher. It failed about 1 run in 5, and 0.101.1 shipped it. | `6523891` on `upgrade/iroh-docs-v0.101`; released in 0.101.3 | carried | Low conflict risk. No upstream-tag-based topic branch exists by design: it needs both row 14's test (an Aster addition) and row 16's behaviour, which coexist only on the integration branch. If row 16 is ever ported, port this with it. **Do not reintroduce a partition of completions by origin or entry count**: no such partition exists, and two attempts at one shipped or nearly shipped defects (see History, 0.101.2 and 0.101.3). |
| 21 | none (integration branch only; see row 20) | **Public API addition.** Re-exports `SyncDetails`, the `Ok` type of the public `SyncEvent::result` field, which was previously unnameable outside the crate (a caller could read a completion's counts by inference but could not construct or annotate one). Also corrects `SyncEvent::finished`/`started`, whose doc comments were swapped, and documents what origin and entry counts do not establish. Files: `src/engine.rs`, `src/engine/live.rs`. | Row 20's unit tests construct synthetic completions and cannot be written without a nameable `SyncDetails`. | `6fbe973` on `upgrade/iroh-docs-v0.101`; released in 0.101.3 | carried | Low conflict risk. Adds no behaviour and changes no type; it makes an existing public API nameable. Recorded as a surface change rather than folded into the test patch that needed it. Drops out cleanly if upstream adds the same re-export. |
| 22 | `fix/alreadysyncing-wedge` (tip `dd71c384be`, stacked on `fix/syncfinish`; backfilled) | A connect rejected by the remote as `AlreadySyncing` left `PeerState` in `Running{Connect}` forever, refusing every later attempt as already running, so the peer wedged until restart. The fix lets the rejected connect's own abort reset the state, while a stale abort arriving after a reciprocal accept has taken ownership must not erase that live exchange. Files: `src/engine/live.rs`, `src/engine/state.rs`, `tests/sync_alreadysyncing_wedge.rs`. | portal-sync daemons dial trees at startup and on grant changes; two daemons connecting to each other simultaneously hit the `AlreadySyncing` rejection routinely. | `dd71c384be` / `287ef24` + `f38c2a5`; released as 0.101.4 | carried | Medium conflict risk in the per-peer sync state machine. Stacked on `fix/syncfinish` because its unit tests assert row 16's `resync_requested`; port rows 16 and 22 together. The topic branch was reconstructed after release, so its trailers point at the upgrade-branch commits (see History). Three deterministic unit tests in `engine::state` plus the two-node integration wedge test pin the behaviour. 0.101.4 skipped the fmt/clippy gates; `00d1a3b9` restores them. Row 39 later made the abort's reset silent (no `SyncFinished(Err)`/`PendingContentReady`). |
| 25 | `fix/durable-set-bytes` (tip `77385ea71b`) | Adds `Doc::set_bytes_durable`: `add_bytes` → `sync_db` → `insert_local`. The blob store acknowledges imports inside an open write batch and commits later, so plain `set_bytes` can leave a durable document record naming blob metadata that was never committed after a hard kill (measured: reopen reports `NotFound` for the published hash). The barrier is a top-level blob-store command, so it also commits every earlier import on the same store: one call gives whole-pipeline ordering for import-payloads-then-publish-record flows. `set_hash` deliberately unchanged (reference-without-content contract). New `SetDurable` protocol variant added at the enum tail (positional serialisation). Files: `src/api.rs`, `src/api/actor.rs`, `src/api/protocol.rs`, `tests/durable_set_crash.rs`. | portal-sync's publish pipeline (portal-cas manifest writes) needs the record-never-dangles direction for its OI-018; the reverse crash window self-heals by rescan. | `77385ea71b` / `a0192b7`; released as 0.101.5 at `0db8c5cc` | carried | Low conflict risk (additive API). Crash witness `tests/durable_set_crash.rs` SIGKILLs a child on the ack and reopens the blob store demanding `Complete`, five rounds; `DURABLE_CRASH_MODE=plain` reproduces the dangling state as a manual diagnostic. Not a power-loss guarantee for data files. |
| 36 | `fix/live-actor-task-panic` (tip `6bdff10`, based on `85ec38b4`, 0.101.5-p2) | The live actor applied `?` to every `join_next` result of its connect, accept and download task sets, so one task that panicked (or was cancelled) returned a `JoinError` from `run_inner`; `shutdown()` then stopped gossip and the sync actor, and every later docs call on the node failed with tokio's "channel closed". The actor now joins with `join_next_with_id` and records per task id what it is for: `(namespace, peer, reason)` for a connect, the `(namespace, peer)` an accept has read from its request (set by the accept callback), `(namespace, hash)` for a download. A failed task is logged with `warn!` and handled as an ordinary failure of that exchange: `on_sync_finished(.., Err)` releases the peer's `Running` state (so a later `start_sync` with that peer runs), a download goes back to `missing_hashes`; an accept that fails before reading its request has nothing to release. Mirrors how `GossipState::progress` already treats cancelled receive loops. File: `src/engine/live.rs`. | Aster review finding TM-2: the .NET docs parity test once failed with `aster_doc_start_sync: channel closed` under a full gate (runbook row 116), the signature of a stopped live actor; without this patch one panicking sync takes a node's docs down for the rest of the process. The panic itself was not reproduced then (Aster `core/tests/docs_join_leave_restart.rs`, join → leave → start_sync under load, 5 760 sequences, no panic); row 37 later found it. | `6bdff10` / same commit on `upgrade/iroh-docs-v0.101` (fast-forward); released as 0.101.6 at `573efc68` | carried | **Aster's own; no upstream equivalent (checked 2026-10-17): upstream `main` (`8cfeacb`, 2026-08-19) still has `res.context("running_sync_connect closed")?` and the `TODO: abort_all and join_next all JoinSets to catch panics` in `shutdown`; open issue #65 ("Iroh aborts under high load", 2024) reports the symptom without a fix; open PRs #106–#114 do not touch the task joins.** Drop when upstream stops propagating task `JoinError`s out of the live actor. Low–medium conflict risk in `run_inner`'s select arms and the three spawn sites (rows 15, 18 and 22 touch the same file). Test: `engine::live::task_failure_tests::panicked_sync_task_leaves_the_actor_alive` (a `cfg(test)` fault hook panics the next connect task for a namespace; the round fails with the panic, then `start_sync` with the same peer reconciles the entry); with upstream's `?` the event stream ends because the actor stopped. lib 83, client 5, durable_set_crash 1 (1 ignored), gc 1, sync 27 (3 ignored), sync_alreadysyncing_wedge 1, doc 1; clippy `--all-features --all-targets -D warnings`, fmt and `--no-default-features` check clean. |
| 37 | `fix/accept-outcome-after-error` (tip `a9ea085`, based on `573efc68`, 0.101.6) | `BobState::run` takes `progress` before each `sync_process_message` and puts it back only on success, so a step that fails (as when a leave closes the replica mid-sync) leaves it `None`. `handle_connection` then asks for `state.into_outcome()` before it looks at the result, and `into_outcome` unwrapped it: the accept task panicked with `Option::unwrap()` on a `None` at `codec.rs:290`. `into_outcome` now returns an empty `SyncOutcome` in that case; the outcome is only reported for a successful run. File: `src/net/codec.rs`. | Aster `core/tests/docs_join_leave_restart.rs` (join → leave → start_sync under load) caught it in release candidate 14 (2026-10-19): "1 panic(s), 0 failed pair(s)". Very likely the panic row 36 could not reproduce: before row 36 it stopped the live actor and every later docs call failed with "channel closed"; with row 36 it fails one exchange. | `a9ea085` / same commit (fast-forward); released as 0.101.7 at `df48e810` | carried | **Aster's own; no upstream equivalent:** the unwrap is upstream code unchanged since `f1c3cf9` (the 2024 rename). Drop when upstream stops unwrapping the progress on the error path. Low conflict risk (one function). Test: `net::codec::tests::into_outcome_after_a_failed_step_is_empty`. lib 84, client 5, durable_set_crash 1 (1 ignored), gc 1, sync 27 (3 ignored), sync_alreadysyncing_wedge 1, doc 1; clippy `--all-features --all-targets -D warnings`, fmt and `--no-default-features` check clean. |
| 39 | `fix/alreadysyncing-tiebreak-quiet` (tip `edaa1ec`, stacked on `fix/alreadysyncing-wedge`) | A connect that loses the simultaneous-dial tie-break (the remote rejects it with `AlreadySyncing`, by design: `expected_sync_direction` makes the lower id reject while its own connect runs) is reset to idle but no longer reported. Since row 22 the typed `ConnectError::RemoteAbort(AlreadySyncing)` was converted to an `anyhow` error and routed through `on_sync_finished`, which emitted `SyncFinished(Err)` plus an extra `PendingContentReady` to every subscriber. The abort is now matched while still typed: `NamespaceStates::finish_tiebreak_loss` finishes the `PeerState` (origin-conditional, so a stale abort cannot erase a live accept) and a queued `resync_requested` still re-drives, but no event is emitted and `register_useful_peer`, the sync report broadcast and the redrive are skipped. Every other connect error still goes through `on_sync_finished`. Files: `src/engine/live.rs`, `src/engine/state.rs`, `tests/sync_alreadysyncing_tiebreak.rs`. | portal-sync subscribers saw the spurious `Err` on every simultaneous connect; `tests/sync.rs` `sync_simple` bailed on it (about 1 run in 20, 2 of 17 on the 1.4.0 pins). Closes backlog item T6. | `94b8a5a` (test `ee2c896`) / `9fae81c` (test `434f505`); released in 0.101.8 (`18db38d`) | carried | Low conflict risk (one branch in `on_sync_via_connect_finished`). Stacked on row 22 because it changes how row 22 routes the abort; port rows 16, 22 and 39 together. Preserve the reset, not the silence alone: dropping the `finish` call brings back the wedge. Tests: four `engine::state` unit tests (`tiebreak_loss_*`, `only_the_alreadysyncing_abort_is_a_tiebreak_loss`) and `sync_alreadysyncing_tiebreak`, which holds the higher id's incoming docs connections so the collision is forced; it fails (two `Err` rounds) without the change. |
| 40 | `feat/download-status` (tip `6d958e1`, based on `18db38d`, the 0.101.8 tip) | Adds `Doc::download_status(hash)` and `Engine::download_status(namespace, hash)`: `Queued` for pending scheduler work, `Downloading` for a submitted downloader task (including capacity waits), `NoProvider` when neither exists. Uses the same per-namespace/hash tracking as missing-content redrive; no byte-based guessing. Complete content is checked separately in the blob store. Files: `src/engine.rs`, `src/engine/live.rs`, `src/api.rs`, `src/api/actor.rs`, `src/api/protocol.rs`, `tests/sync.rs`. | Aster P6 distinguishes replicated entries whose content is pending, with progress and an opt-in watch. | `6506761`; released in 0.101.9 (`be3b976`) | carried | Based on the 0.101.8 tip because it reads the scheduler state rows 16, 20 and 22 maintain; port with them. Preserve scheduler state unit coverage and the public API assertion in `sync_redrives_known_missing_content_after_resync`. |
| 41 | `feat/writer-allowlist` (tip `d9c7a80`, based on `be3b976`, the 0.101.9 tip) | Per-document writer allowlist. `Doc::set_allowed_writers(writers)` replaces the set, `Doc::clear_allowed_writers()` removes it and `Doc::get_allowed_writers()` reads it (`None` = any author, the default); the same on `SyncHandle` and `Store` (`set_allowed_writers(&ns, Option<BTreeSet<AuthorId>>)`, `get_allowed_writers`). `validate_entry` rejects an entry whose author is outside the set with the new `ValidationFailure::AuthorNotAllowed`, for local insert/delete (`InsertError::Validation`), gossip inserts and set reconciliation (the entry is skipped and the sync continues, like any invalid entry). `has_news_for_us` ignores heads of disallowed authors so they do not trigger syncs. Stored in a new redb table `writer-allowlist-1` (created at open, no migration), flushed before the setter returns, removed with the replica, not replicated; entries stored before the set was applied are kept. RPC: `SetAllowedWriters` and `GetAllowedWriters` appended at the end of `DocsProtocol`. Files: `src/sync.rs`, `src/store/fs.rs`, `src/store/fs/tables.rs`, `src/actor.rs`, `src/api.rs`, `src/api/actor.rs`, `src/api/protocol.rs`, `tests/writer_allowlist.rs`. | Any holder of a namespace secret could write under any author it owns; upstream checks namespace, signatures and timestamp but not the author. Aster enrollment needs fleet registry and policy documents to accept entries only from enrolled/root authors (handover-2s step 5). | `416253e`; released in 0.101.10 (`27b9705`) | carried | **Aster's own; no upstream equivalent.** Based on the 0.101.9 tip because the RPC variants are positional and follow row 40's `DownloadStatus`; port after row 40. Low–medium conflict risk in `validate_entry`, `Replica::insert_entry`/`sync_process_message`, `Store::has_news_for_us` and the `Tables` structs. Tests: `sync::tests::test_allowed_writers_{local,sync}_{memory,fs}` (local, delete and single remote-entry rejection; empty set; clear; removal with the replica; two-replica reconciliation where the disallowed author's entries are skipped twice and arrive after clearing; heads filter), `test_allowed_writers_persist_fs` (survives reopen), and `tests/writer_allowlist.rs` (two nodes over the public API: sync rejection, local rejection with the key held, allowed entries still syncing both ways, clearing). All fail with the check disabled. `cargo test --locked --all-features`: lib 94, client 5, durable_set_crash 1 (1 ignored), gc 1, sync 27 (3 ignored), tie-break 1, wedge 1, writer_allowlist 1 (10/10 repeated), doc 1; clippy `--all-features --all-targets -D warnings`, fmt and `--no-default-features` check clean. |
| 42 | `fix/sync-finished-after-takeover` (tip `908a770`, based on `22bb666`, the 0.101.10-p2 tip) | `on_sync_finished` dropped the `SyncFinished` of an exchange that completed but no longer owned its `(namespace, peer)` state slot. Row 39's premise, that a connect rejected with `AlreadySyncing` is covered because "the reciprocal exchange does the work and reports it", fails when that exchange is not the one that ends up reported. Observed sequence (Aster `revoke_reaches_a_direct_only_server_by_the_address_peer_carries`, `iroh_docs=debug`): our connect B (`Resync`) to P is running; an incoming accept from P takes over the slot and finishes it to idle while B still runs; a new connect A (`DirectJoin`) is rejected by P (busy accepting B) and quietly reset; B then completes, `PeerState::finish` finds the slot idle (`sync state finish called but not in running state`) and returns `None`, and B's event is discarded. No `SyncFinished` ever reached a waiter, although the sync had genuinely completed. The same loss happens if A is still running when B completes (origin mismatch, row 22). Ownership rule now: slot ownership (origin-conditional `finish`, row 22) decides only the bookkeeping, that is whether the slot resets and whether a queued resync runs. It no longer decides whether a completed exchange is reported. When `finish` returns `None` for a successful result, `on_sync_finished` still emits `SyncFinished(Ok)` with the real origin and result (start time derived from the exchange's timings), runs the redrive of missing content and the `PendingContentReady` bookkeeping (the exchange queued content hashes like any other), and has already registered the useful peer and broadcast the sync report (those never depended on the slot); it leaves the slot untouched and runs no resync (the live owner's own finish resets it). A failed displaced exchange stays unreported, and row 39's quiet tie-break loss is unchanged. File: `src/engine/live.rs`. | A Resync connect that completed while its slot had been taken over was never reported; waiters on `SyncFinished` (Aster revoke propagation to a direct-only server) timed out. | `908a770` (test `552588e`) / `057930a` (test `faa2777`); released in 0.101.1011 (`caaa93b`) | carried | Low conflict risk (one `match` in `on_sync_finished`). Port with rows 22 and 39, whose bookkeeping it relies on. Not a replacement for them: the reset in row 22/39 must stay. Tests (`engine::live::takeover_tests`, driving the real `LiveActor` handlers with the state machine, no timing): `a_completed_connect_is_reported_after_its_slot_was_taken_over` replays the observed sequence and fails without the change (no event); `a_reported_displaced_exchange_leaves_the_live_one_running` checks the displaced success is reported while connect A keeps its slot. lib 96, client 5, durable_set_crash 1 (1 ignored), gc 1, sync 27 (3 ignored), sync_alreadysyncing_tiebreak 1, sync_alreadysyncing_wedge 1, writer_allowlist 1, doc 1; clippy `--all-features --all-targets -D warnings` clean; `sync_simple`, `sync_alreadysyncing_tiebreak`, `sync_alreadysyncing_wedge` and the `engine::` unit tests looped 60 times with no failure. |
| 43 | `fix/gossip-cancelled-task-spin` (tip `870a36b`, based on `caaa93b`, the 0.101.1011 tip) | `GossipState::progress` skipped a receive loop that ended cancelled (`continue`) but kept its `active` entry, and `is_empty` read `active`. A loop cancelled other than by `quit`, as a shutting-down runtime cancels it, left an entry with no task: the live actor's `progress` branch (`if !self.gossip.is_empty()`) stayed enabled, `join_next` on the empty task set returned `None` at once, `progress` returned `Ok`, and the `select!` loop spun inside one poll without yielding. The runtime's shutdown waited on that worker forever (Aster FFI `gateway_identity::a_client_publisher_is_not_restarted_per_enrolled_server` hung in `aster_runtime_close_and_wait`; a stack sample showed `LiveActor::run_inner` busy on one worker). `is_empty` now reads the task set, and a cancelled loop's entry is removed by task id, so a later `join` starts a new loop. File: `src/engine/gossip.rs`. | A runtime shutdown could hang forever in the live actor. | `870a36b`; released in 0.101.1012 (`f1228b4`) | carried | Low conflict risk (`is_empty` and one match arm). Test `engine::gossip::tests::a_cancelled_receive_loop_leaves_nothing_to_wait_on` aborts a loop's task directly and fails without the change (the entry stays). `cargo test --locked --all-features`: lib 97, client 5, durable_set_crash 1 (1 ignored), gc 1, sync 27 (3 ignored), tie-break 1, wedge 1, writer_allowlist 1, doc 1; clippy `--all-features --all-targets -D warnings` and fmt clean. |
| 45 | `fix/content-ready-before-insert` (tip `3dd03b5`, based on `35226e6`, the 0.101.1012-p2 tip) | An entry relayed by gossip (not received from its author) is inserted with `ContentStatus::Missing` and waits for a neighbor's `ContentReady`, which `on_neighbor_content_ready` honours only while the hash is in `missing_hashes`. The live actor's `select!` is biased to its inbox, where `ContentReady` arrives, over its replica events, where the entry's `RemoteInsert` arrives after the sync actor applies it. Under load the `ContentReady` was handled first, while the hash was not missing yet, and dropped; the `RemoteInsert` then marked the hash missing, and nothing fetched it until the next sync with a peer that had it, which in steady state never comes. A relayed entry now queues downloads from the providers already recorded for its hash (`known_providers`, from `hash_providers`). File: `src/engine/live.rs`. | Aster's shared topology (Go `TestTopology_MeasuredPeersSharedSnapshotAndOwnership`, Linux CI) never converged on a loaded host: with gossip neighbors 0–2–1, nodes 0 and 1 each lacked every record of the other for 180 s while node 2 held all of them. | `3dd03b5` / `6f8d526`; released in 0.101.1013 (`291471c`) | carried | Low conflict risk (one arm of `on_replica_event`). Test `engine::live::content_ready_order_tests::content_ready_handled_before_its_entry_still_downloads` handles a `ContentReady` then the relayed entry and fails without the change (status `NoProvider`). `cargo test --all-features`: lib 98, client 5, durable_set_crash 1 (1 ignored), gc 1, sync 27 (3 ignored), tie-break 1, wedge 1, writer_allowlist 1, doc 1; clippy `--all-features --all-targets -D warnings` and fmt clean. |
| 46 | `feat/clock-source` (tip `a764c4f`, based on `291471c`, the 0.101.1013 tip) | Pluggable clock. `sync::Clock` (`now() -> Result<u64, ClockUnavailable>`, `observe(remote) -> bool`) with `SystemClock` as the default; set with `Builder::clock(Arc<dyn Clock>)`, `Engine::spawn_with_clock` or `SyncHandle::spawn_with_clock`, held per replica (`ReplicaInfo::set_clock`). With a clock set, local inserts and deletes are stamped by `clock.now()`, an `Err` fails them with the new `InsertError::Clock` and stores nothing, and local entries skip the future-shift check; remote entries are screened by `clock.observe` instead of the fixed 10-minute shift, and a refused entry is skipped by sync like any invalid entry and offered again on a later sync. Without a clock, behaviour is upstream's. File: `src/sync.rs` (`validate_entry` and its two call sites, `ReplicaInfo`), plus the builder and actor plumbing. | Aster stamps docs entries from its hybrid logical clock so last-writer-wins follows causality across nodes and survives backward wall-clock steps. | `cb01266`, `a764c4f` / `967f750`, `1bb9637`; released in 0.101.1014 (`1bb9637`) | carried | **Aster's own; no upstream equivalent.** Medium conflict risk in `validate_entry` (row 41's allowlist check runs first, then the clock rule; the cherry-pick conflicted there once), its two call sites, `ReplicaInfo` and the actor's `open`. Re-check all of them when row 41 or the capability patches change. Tests: `sync::tests::test_clock_stamps_local_records`, `test_clock_observe_refuses_then_accepts_on_later_sync`, `test_local_entries_skip_future_limit_with_clock`, `test_unavailable_clock_fails_local_writes` and `test_no_clock_keeps_future_shift_rule`. `cargo test`: 141 passed, 0 failed (4 ignored); clippy `--all-features --all-targets -D warnings` and fmt clean. |
| 47 | `fix/sync-inactivity-timeout` (tip `f09a416`, based on `1bb9637`, the 0.101.1014 tip) | Bounds a sync exchange by inactivity. Every step that depends on the peer (connect, `open_bi`/`accept_bi`, each message read and write in the alice and bob loops, `finish`/`stopped`/`read_to_end`) fails if it makes no progress for the limit; the limit restarts whenever the peer makes progress, so a large sync is not cut off. Reads and writes go through `net::idle::IdleTimeout`, which times an operation only while it is pending. On expiry the exchange ends with the new `ConnectError::Timeout` or `AcceptError::Timeout`, the connection is closed with an application error code, and the normal finish path returns the per-peer state to `Idle` (and runs a queued resync). Default 30 s (`net::DEFAULT_SYNC_INACTIVITY_TIMEOUT`); set with `Builder::sync_inactivity_timeout(Duration)` or `Engine::spawn_with_options`; `connect_and_sync_with_timeout` and `handle_connection_with_timeout` take it explicitly and `connect_and_sync`/`handle_connection` keep their signatures with the default. Files: `src/net.rs`, `src/net/idle.rs`, `src/engine.rs`, `src/engine/live.rs`, `src/protocol.rs`. | Neither side of an exchange was bounded beyond QUIC's idle timeout, and keep-alives hold a connection open indefinitely. An exchange whose peer stopped answering therefore kept the per-peer state `Running`, which refuses new connects (`start_connect`) and incoming requests (`AlreadySyncing` or the id tie-break) for the life of the process. Aster CI saw nodes 0 and 1 never receive each other's records for 3 minutes while node 2 had both, consistent with this. | `f09a416` / `602c0d7`; 0.101.1015 (`2bef072`) | carried | **Aster's own; no upstream equivalent.** Based on the 0.101.1014 tip rather than `v0.101.0`: it builds on the engine plumbing of rows 36, 37 and 46 (`into_outcome`, the accept bookkeeping, `spawn_with_clock`), so it conflicts with a bare-tag base. Medium conflict risk in `net.rs` (`connect_and_sync`, `handle_connection`, the error constructors) and `LiveActor::sync_with_peer`/`handle_connection`; the error constructors `ConnectError::sync` and `AcceptError::sync` classify the idle-timeout `io::Error`, so every new `?` on the codec path is covered. Tests: `net::idle::tests::*` (paused-clock unit tests: silent read and blocked write fail at the limit, a transfer that keeps moving outlives it, time between operations does not count) and `tests/sync_inactivity_timeout.rs` (`dialer_gives_up_on_a_peer_that_stops_answering`, `acceptor_gives_up_on_a_dialer_that_stops_mid_exchange`, `acceptor_gives_up_on_a_dialer_that_sends_a_partial_request`, `a_normal_sync_is_unaffected`); the three stall tests fail without the limit (no `SyncFinished`, connection never closed). `cargo test --all-features`: lib 108, client 5, durable_set_crash 1 (1 ignored), gc 1, sync 27 (3 ignored), tie-break 1, wedge 1, inactivity 4, writer_allowlist 1, doc 1; clippy `--all-features --all-targets -D warnings` and fmt clean. |
| 48 | `feat/future-shift-tolerance` (tip `6cd1b5b`, based on `2bef072`, the 0.101.1015 tip) | Without a [`Clock`], remote entries are refused when stamped more than a fixed ten minutes ahead of system time. The shift is now a per-replica value (`ReplicaInfo::max_future_shift`, defaulting to `MAX_TIMESTAMP_FUTURE_SHIFT`, unchanged), set with `Builder::max_future_shift(Duration)`, a new last argument of `Engine::spawn_with_options` and `SyncHandle::spawn_with_options`, and applied in `validate_entry`'s no-clock branch on both delivery paths. With a clock set the clock owns the timestamp rules and the shift is ignored. Files: `src/sync.rs`, `src/actor.rs`, `src/engine.rs`, `src/protocol.rs`. | portal-sync (aster-request.md B-2): stock NTP hosts can clock ahead by more than the fixed ten minutes, so the docs engine refused their entries as too far in the future; the coordinator needs the tolerance configurable per deployment. | `6cd1b5b` / `b4c46f6`; released in 0.101.1016 | carried | **Aster's own; no upstream equivalent.** Medium conflict risk in `validate_entry` and `ReplicaInfo` (row 46's clock patch lives there) and in the spawn plumbing (`Engine::spawn_with_options` already gained the row 47 timeout as its previous last argument). Tests: `sync::tests::test_custom_future_shift` (insert path) and `test_custom_future_shift_in_sync` (an entry beyond the default shift is refused in sync, accepted with a larger one). `cargo test --all-features`: lib 110, client 5, durable_set_crash 1 (1 ignored), gc 1, sync 27 (3 ignored), tie-break 1, wedge 1, inactivity 4, writer_allowlist 1, doc 1; clippy `--all-features --all-targets -D warnings` and fmt clean. |
| 49 | `feat/observable-repairable-rejects` (tip `e91b2a1`, based on `6cd1b5b`) | Validation rejects become observable and repairable on both delivery paths. `SyncOutcome` gains `rejected: Vec<RejectedEntry>` (`hash`, `timestamp`, `failure`, `retry_after`), collected by the sync-side `validate_entry` closure; a `TooFarInTheFuture` entry carries the `retry_after` delay after which it will pass, and the live actor logs the rejects (rate-limited per namespace), counts them (`entries_rejected_validation`) and schedules a `DeferredValidation` re-sync with every neighbor at that deadline, queued by `start_connect` (like `NewNeighbor`/`SyncReport`) if a sync is already running. On the gossip path `insert_remote` now returns `InsertRemoteError` (`Actor`, `Validation { failure, retry_after }`, `Insert`) and the receive loop feeds `ToLiveActor::DeferredResync` for future rejects instead of dropping them. Files: `src/sync.rs`, `src/actor.rs`, `src/engine/state.rs`, `src/engine/gossip.rs`, `src/engine/live.rs`, `src/metrics.rs`. | portal-sync (aster-request.md B-3): refused entries were dropped silently, with no event, metric or retry, so a peer whose entries another refused stayed incomplete until some unrelated trigger; the coordinator needs rejects visible and repaired automatically. | `e91b2a1` / `e61db46`; released in 0.101.1016 | carried | **Aster's own; no upstream equivalent.** Low conflict risk (new field on `SyncOutcome`, a new error variant, new live-actor state). Tests: `sync::tests::test_sync_reports_rejected_entries`, `actor::tests::insert_remote_reports_validation_failure`, `engine::state::tests::deferred_validation_during_running_sync_queues_a_resync`, `engine::live::task_failure_tests::rejected_entries_schedule_a_deferred_resync`. `cargo test --all-features`: lib 114, client 5, durable_set_crash 1 (1 ignored), gc 1, sync 27 (3 ignored), tie-break 1, wedge 1, inactivity 4, writer_allowlist 1, doc 1; clippy `--all-features --all-targets -D warnings` and fmt clean. |
| 50 | `fix/lagged-resubscribe-resync` (tip `2bbbf78`, based on `e91b2a1`) | A gossip `Event::Lagged` no longer silently drops entries. The receive loop reports it to the live actor (`ToLiveActor::GossipLagged`), which quits and re-joins the topic once per minute per namespace: the fresh subscription re-reports the neighbors, whose `NewNeighbor` edges trigger the repair sync rounds, and the reaction is logged and counted (`doc_gossip_lagged`). Files: `src/engine/gossip.rs`, `src/engine/live.rs`, `src/metrics.rs`. | portal-sync (aster-request.md C): a stalled subscriber overflowed the topic's 256-event broadcast channel and the skipped puts were dropped permanently; f01 observed a live recovered Lagged at 100k events, and review r1 said implement C regardless of the pending f01 report. | `2bbbf78` / `ff98698`; released in 0.101.1016 | carried | **Aster's own; no upstream equivalent.** Low conflict risk (one receive-loop arm, one live-actor handler). Test: `engine::live::task_failure_tests::gossip_lag_resubscribes_and_resyncs` stalls the receiver's first remote insert, bursts 3000 entries (more than the 2048 subscription buffer plus the 256 topic channel), and asserts the lag metric plus full convergence through the repair round; it fails without the change. `cargo test --all-features`: lib 115, client 5, durable_set_crash 1 (1 ignored), gc 1, sync 27 (3 ignored), tie-break 1, wedge 1, inactivity 4, writer_allowlist 1, doc 1; clippy `--all-features --all-targets -D warnings` and fmt clean. |
| 51 | `fix/hold-publish-tag-until-protected` (tip `f70f78a`, based on `c8d006e`) | A GC sweep can collect a freshly published blob: the sweep's protect enumeration ran before the publish's document record was inserted, its tag traversal ran after the publish's temp tag was dropped, and its candidate list is read at sweep time, so the blob satisfies the delete. The publish paths (`doc_set`, `doc_set_durable`) now hold the temp tag past the RPC return until the engine's next protect enumeration: the enumeration flushes and reads committed state, so the first one after the insert has observed the record, and the sweep whose enumeration missed it still sees the tag at mark time (the GC loop runs sweeps serially, so no enumeration can release the tag mid-sweep). `Engine` gains an internal `protect_notify` (`tokio::sync::Notify`, `None` without a protect handler, when the tag drops immediately as before); `Engine::protect_notify()` exposes it, and the protect task wakes it after each completed enumeration. `doc_set_hash` is unaffected (it references existing content). Files: `src/engine.rs`, `src/api/actor.rs`. | portal-sync (aster-request.md §D): f01 reproduced 1/6 — a GC sweep deleted a freshly published entry, leaving a durable document record whose content reopens as missing. The coordinator asked for the tag held until the record is committed and visible to the protect enumeration, or an age-grace on the sweep; the tag hold is the fix (the existing blobs-side delete-time temp-tag filter, blobs fork `d3a95af3`, backstops the tag's creation window). Note: `doc_import` (import_file) keeps its own tag bookkeeping and was not changed. | `f70f78a` / `258358e`; released in 0.101.1017 | carried | **Aster's own; no upstream equivalent.** Low conflict risk (one engine field + notify, a helper on the RpcActor, two call sites). Test: `tests/gc_publish_wedge.rs::blob_published_before_a_sweep_enumerates_survives_it` asserts both set paths still hold the tag after the publish returns and release it once a protect enumeration has run (a manual `cb` + `gc_run_once`, as `run_gc` drives it), and that the sweep does not collect either blob; it fails without the hold. `cargo test --all-features`: lib 115, client 5, durable_set_crash 1 (1 ignored), gc 1, sync 27 (3 ignored), tie-break 1, wedge 1, inactivity 4, writer_allowlist 1, doc 1, gc_publish_wedge 1; clippy `--all-features --all-targets -D warnings` and fmt clean. |
| 52 | `feat/namespace-introspection` (tip `4acfc56`, based on `f70f78a`) | Per-namespace introspection over the doc protocol: `Fingerprint`, `Sequence` and `EntriesSince` requests (variants appended at the end of the positional `Request` enum) with `Doc::namespace_fingerprint` / `namespace_sequence` / `entries_since` wrappers. The store maintains a BLAKE3 fingerprint over every record's `(namespace, author, sequence, key, content_hash, content_len)`, updated on insert in O(1); assigns each insert a per-namespace monotonic insertion sequence; and replays rows in insertion (touch) order from a sequence, each key resolved to its latest row, a delete as a tombstone (empty-content hash). Files: `src/store/fs.rs`, `src/store/fs/tables.rs`, `src/sync.rs`, `src/actor.rs`, `src/api.rs`, `src/api/actor.rs`, `src/api/protocol.rs`, `tests/namespace_introspection.rs`, `tests/util.rs`. | portal-sync (aster-request.md §E): the coordinator needs cheap equivalence queries over a namespace — a fingerprint to compare replicas without shipping rows, a sequence to know whether a peer moved, and a replay of entries since a position. Rust-only surface for now; a C ABI and binding parity pass is planned. | `a9fa27d`, `7b1cef5`, `4acfc56`; released in 0.101.1018 | carried | **Aster's own; no upstream equivalent.** Low conflict risk (new redb tables, new RPC variants at the enum tail). Test: `tests/namespace_introspection.rs::fingerprint_sequence_and_replay_over_the_api` (fresh namespace = empty-set fingerprint and sequence 0; inserts and deletes advance both; replay from a sequence resolves each key to its latest row and deletes to tombstones; a foreign sequence errors). `cargo test --all-features`: 166 passed, 4 ignored; clippy `--all-features --all-targets -D warnings` and fmt clean. |
| 53 | `fix/durable-set-record-flush` (tip `7766359`, based on `4acfc56`) | `set_bytes_durable` committed the blob metadata before acknowledging but left the document record in the actor's open write transaction, visible only on the 500 ms flush timer, so a hard kill in that window lost the record while its blob metadata was durable. The publish path now flushes the store after the local insert, so the acknowledgement covers both; the crash witness reopens the node after the kill and demands the record itself (`get_exact`), not just the blob. Files: `src/api/actor.rs`, `tests/durable_set_crash.rs`. | portal-sync (aster-request.md round-3 flush ask): the publish barrier must cover the document record, not only the blob metadata — otherwise a crash after the ack can still lose the published manifest entry. | `7766359`; released in 0.101.1018 | carried | **Aster's own; no upstream equivalent.** Low conflict risk (one flush call after the insert in `doc_set_durable`). Test: the extended `tests/durable_set_crash.rs` witness kills the child on the ack, reopens the node on the same directory and demands the record; it fails without the flush. `cargo test --all-features`: 166 passed, 4 ignored; clippy `--all-features --all-targets -D warnings` and fmt clean. |
| 54 | `feat/inline-values` (tip `374d8ed`, based on `7766359`) | Inline values: entries at or below a size threshold (default 1024 bytes, `Builder::max_inline_value_size`, 0 disables) carry their value inside set-reconciliation and gossip messages instead of triggering one value-blob download round trip per entry. Ranger messages carry `Option<Bytes>` per entry; the sync actor attaches locally complete values to outgoing messages in one batch read (`get_bytes_many_if_complete`) and imports incoming ones after verifying hash and length, holding temp tags until the next protect enumeration (row 51's notify). Gossip `Op::Put` carries an optional value, sent when the author has the content and it fits the threshold, falling back to the bare entry when the inlined message exceeds the 4096-byte gossip cap. The wire shape changed (struct variant plus the optional ranger payload), so the inline format is negotiated: the endpoint advertises a second ALPN (`/iroh-sync/2`), the dialer tries Inline first and falls back to the legacy format, and a mixed-version pair degrades to the old wire instead of decoding garbage. Incoming gossip values are validated (size and hash) before import, and the live actor imports only values it still wants. An imported value marks the entry `Complete` before the insert event is emitted, so the normal pending-download path (row 10) turns into a zero-network `ContentReady`. Files: `src/ranger.rs`, `src/sync.rs`, `src/actor.rs`, `src/engine.rs`, `src/engine/live.rs`, `src/engine/gossip.rs`, `src/protocol.rs`, `tests/inline_values.rs`, `tests/util.rs`, `tests/sync.rs`. | portal-sync (aster-request.md §F): one blob per manifest entry (fork-verified: no inlining, one queued download per entry), an RTT on every edit's value-blob fetch, ~2M round-trip-bound downloads on a 1M-file join. The per-directory batching alternative is recorded as the rejected §6 fallback. | `374d8ed`; released in 0.101.1018 | carried | **Aster's own; no upstream equivalent.** Low conflict risk (one field on the ranger tuples and its callbacks, one gossip variant, spawn plumbing next to rows 47/48's arguments). Tests: `tests/inline_values.rs::gossip_inlines_small_value` and `sync_exchange_inlines_only_below_threshold` — the author node refuses the blobs ALPN, so content that ends up complete on the receiver can only have arrived inlined; a value one byte over the threshold stays incomplete. `cargo test --all-features`: 168 passed, 4 ignored; clippy `--all-features --all-targets -D warnings` and fmt clean. |
| 57 | `fix/i-stall-hardening` | Moves the live actor's gossip broadcasts off its serial loop onto an announcer task with a bounded queue (cap 1024, `try_send`; a full queue drops the broadcast, counts `announce_queue_full_drops` and schedules a `GossipLagged` re-subscribe + resync — deliberate, counted loss), and splits control messages out of the `ToLiveActor` inbox into their own channel (cap 64), polled ahead of data (cap 256) in a biased `select!`. Broadcast sites: `broadcast_neighbors` and `emit_content_ready`. Files: `src/engine.rs`, `src/engine/announce.rs`, `src/engine/gossip.rs`, `src/engine/live.rs`, `src/metrics.rs`. | §I bench (`_internal/docs/aster-rpc/261103_i-bench-deadlock.md`): the hub awaited the gossip broadcast inside its serial loop, so a gossip actor wedged at the QUIC uni-stream credit wall (gossip rows 55/56) took docs down with it — the full 64-cap inbox then refused `StartSync` and every later API call. The announcer moves backpressure off the hub loop (the hub never awaits gossip); the control split guarantees control messages are not stuck behind a data flood. | `75a9d72` (same commit on topic and upgrade) | carried | Released in 0.101.1019, which is otherwise a gossip re-pin wave (gossip `2c2cc98`, then `d2e14fb3`, `7f8bbbca`, `602bbb71`; rows 55, 56, 58 there). The tag names the last re-pin `e400fb0`, not the version-bump `0be65ed`. |
| 59 | none recorded | Answers whole-namespace `get_fingerprint` scans from the maintained `namespace_fingerprint` aggregate: `StoreInstance::get_fingerprint` short-circuits on `range.is_all()` to the O(1) aggregate the fork already maintains at write time, instead of scanning every record row per session. A `debug_assertions` fast-path-equals-scan assert; the test-only `entry_remove` XORs the removed row out; the equality-test helper folds the test-only `all()` iterator directly (independent scan); a two-store init/process round trip proves the sync-facing path. Files: `src/store/fs.rs`, `src/ranger.rs`. | Every set-reconciliation session opens with a whole-namespace `RangeFingerprint`; both sides scanned O(N) on the docs actor thread, every session, even when the namespaces already agree (aster-request.md \u00a7G; scope `261104_docs-fingerprint-scope.md`). Timings: 2k records 435 \u00b5s \u2192 86 ns, 100k 22.47 ms \u2192 91 ns. | `b021ab5`; released in 0.101.1020 | carried | Aster's own; no upstream equivalent. Recursion scans (`src/ranger.rs:587`) are unchanged: a genuinely differing namespace still pays O(range) per split, which is the work needed to find the difference. A false mismatch only recurses (slow, correct). |
| 60 | none recorded (upstream cherry-picks) | Clamps remote sync ranges to the session namespace (upstream `c3c0ccd`, #117) and hardens the API around untrusted range bounds (upstream `8cfeacb`, #119). #117 closes a cross-namespace content leak: `get_range` \u2014 and `get_fingerprint`, which delegates to it \u2014 built its redb bounds from remote-supplied range endpoints with no namespace clamp, and the inline-values wire attached locally complete blobs filtered only by size, so a peer holding one ticket could read other namespaces' small values. Files: `src/store/fs.rs`, `src/sync.rs`, `src/ranger.rs`, `src/api.rs`, `src/actor.rs`. | Fork hardening for the same leak surface (aster-request.md \u00a7G correction: land with or before A as its own line). | `c2824d0` (upstream `c3c0ccd`), `8619a26` (upstream `8cfeacb`); released in 0.101.1020 | carried | Cherry-picked with `-x` provenance. #119 needed one hand-resolved hunk in `remove_prefix_filtered`: upstream's `RecordsBounds::author_prefix(self.namespace, \u2026)` taken, the fork's aggregate XOR-out kept. #117's upstream notes document an adjacent unfixed issue: a <64-byte remote `RecordIdentifier` panics the docs actor thread (availability-only; candidate Aster follow-up). |
| 61 | none recorded | Carries the caller's \u22641024 B bytes from `doc_set` through `insert_local` into `Event::LocalInsert { value: Option<Bytes> }`, so the live actor's `LocalInsert` arm announces `PutValue` from the carried bytes instead of awaiting a blob-store `get_bytes` read on its loop. Gated by the engine's `max_inline_value_size` and the gossip message cap; hash-only sets and imports pass `None` and keep the read path verbatim. Receiver hash validation is unchanged \u2014 it remains the integrity gate. Files: `src/sync.rs`, `src/api/actor.rs`, `src/engine.rs`, `src/engine/live.rs`, `tests/inline_values.rs`. | The live actor's per-write blob read was 86\u201390% of the `LocalInsert` arm (fork-side A/B: p50 7.2\u20137.8 \u00b5s \u2192 0.75\u20130.83 \u00b5s, ~9\u201310\u00d7); portal-scale live inserts are all \u22641024 B (aster-request.md \u00a7H; scope `261104_docs-live-inline-scope.md`). Freshness path unchanged (entry + value in the same gossip wave). | `3dc3350`; released in 0.101.1020 | carried | Aster's own. Wire, config and facade unchanged. Tests prove the carry: the author's blob store never holds the bytes (`BlobStatus::NotFound`) and the reader still completes content from the announce alone. `cargo test --all-features`: 185 passed, 4 ignored; clippy and fmt clean. |
| 62 | none recorded | A manual `Deserialize` on `RecordIdentifier` rejects identifiers below 64 bytes (namespace + author) at decode. The derived impl carried no length invariant, so a crafted <64-byte identifier decoded into the slicing accessors (`to_byte_tuple`/`as_byte_tuple`/`key`), which panic on `get_range`'s `Less`/`Greater` arms inside the docs actor — which runs without `catch_unwind`, so one frame killed the actor. The decode error terminates the session instead. Files: `src/sync.rs`. | #117's upstream notes documented this as an adjacent unfixed upstream issue (availability-only); reproduced 2026-11-04 (a crafted `RangeFingerprint` with two postcard-shaped short identifiers through the responder's `process_message` panicked at `to_byte_tuple`). §G's A short-circuits only `is_all()`, so it did not close the class. | `12655cd`; released in 0.101.1021 | carried | Aster's own. Covers both wire formats (Inline and Legacy deserialize the same identifier type). No wire change: valid identifiers round-trip byte-identically, and postcard discards custom serde messages, so the test asserts the `SerdeDeCustom` variant for a complete-but-short payload. |
| 63 | none recorded | Rebuilds the namespace fingerprint from the records table once per replica open: `StoreInstance::rebuild_namespace_fingerprint` scans and overwrites the stored aggregate, wired through `Store::load_replica_info` — the single chokepoint both the docs actor's open callback and `open_replica` go through. A rebuild failure fails the open. Files: `src/store/fs.rs`. | Review ask on 0.101.1020: the aggregate is now authoritative for convergence, and a release build has no scan comparison, so silent divergence would be served indefinitely. One O(N) scan per open replaces the per-session scans the fast path removed and bounds any divergence to one process lifetime. | `4902348`; released in 0.101.1021 | carried | Aster's own. Idempotent (same value rebuilt); a write transaction per open is the cost. Test: corrupt the stored row, assert the O(1) read serves the corruption, then `open_replica` heals it and the healed value survives the next store open. Peer-review note: the open-time scan runs on the docs actor thread (~one blake3 per record); measured once on a 1M-record namespace - p50 322 ms over five opens (276-350 ms), release build on the dev Mac. |
| 64 | none recorded | `insert_with_value` debug-asserts that carried inline value bytes hash to the entry hash and match `len`, and `Event::LocalInsert` documents that every replica-event subscriber — not only the live actor — sees the carried value. Files: `src/sync.rs`. | Review minor on 0.101.1020: the live actor announces the carried bytes as that hash's content, so a mismatch would announce a value every receiver rejects while the blob store holds different bytes under the same hash. Production callers derive the hash from the same bytes, so this is an internal-consistency check. | `833cd6f`; released in 0.101.1021 | carried | Aster's own. Debug-build check only; exercised by the existing `tests/inline_values.rs` suite. |
| 65 | none recorded | Moves the fingerprint rebuild in `load_replica_info` ahead of registering the replica open: the id enters `open_replicas` only after `rebuild_namespace_fingerprint` succeeds, so a failed rebuild leaves the namespace fully closed (removable, retirable) instead of half-open until restart. Files: `src/store/fs.rs`. | Peer-review nit on 0.101.1021: the rebuild was the only fallible step after the tables read, and registering open first made its failure mode a half-open namespace - `remove_replica` and `retire_write_authority` refuse open namespaces. | `c6b0732`; released in 0.101.1022 | carried | Aster's own. No behavior change on the success path; the 0.101.1021 rebuild test is unchanged. Full local suite green (130 lib + 57 integration + doc), fmt and clippy `--all-features --all-targets -D warnings` clean. |
| 66 | none recorded | `entries_since` stops walking the touch index once the page holds `limit` entries, so a page reads O(`limit`) rows instead of the whole tail; rows left by 0.101.1018 (no key index) are skipped when the key index points past them and deduped within a page, so such a key may reappear on a later page. Removing a record (`remove_prefix_filtered`, `entry_remove`) drops its touch rows, and `remove_replica` clears the key index before the records it reads (it iterated the already-cleared records table and leaked every key-index row). Files: `src/store/fs.rs`. | portal-sync V0b 1M-file cell (Aster 0.3.1861): the docs actor thread was bound at 80-99% of a core; each 256-key page from a receiver 900k behind read ~900k index rows and ~900k records, so catch-up was quadratic. Same code since 0.101.1018. | `d13a4ec`; released in 0.101.1023 | carried | Aster's own. Acceptance: a 256-entry page from a 900k tail of 1M records reads exactly 256 index rows (`entries_since_page_reads_limit_rows_1m`, ignored, release build, 41 s); new tests for prefix-delete cleanup, uncompacted rows and the replica-removal key index. Full local suite green (133 lib + 57 integration + doc), fmt and clippy `--all-features --all-targets -D warnings` clean. |
| 67 | none recorded | The insert guard counts empty entries as parents: `parents()` (the `prefixes_of` lookup that `put` checks every insert against) read with `include_empty = false`, so a deletion marker, which is an empty entry, never outranked the older entry being inserted. A peer that had not yet seen a delete synced the removed entries back and they were inserted again, for prefix and exact-key deletes alike. Upstream since `f1c3cf9` (2024-05). Test: `test_stale_entry_after_delete_{memory,fs}` (fails without the fix on both cases). |
| 68 | none recorded | A failed content download is fetched again on its own: the namespace gets a retry (`MissingRetry`) at 1 s, doubling per failure to 60 s, that queues its missing hashes from their known providers and its gossip neighbours, and clears once nothing is missing or the namespace closes. Before, a failed download returned to `missing_hashes` and was redriven only when a later sync round finished, which a quiet swarm (updates by gossip) may never run, so the content stayed missing for good. Test: `failed_content_download_is_retried_without_a_new_sync` (fault hook `fail_next_downloads`; times out with the retry disabled). |
| 69 | none recorded | A graceful close by the peer completes a sync's closing phase: `close_streams` (both sides) treats an application close with code 0 during finish / `stopped` / `read_to_end` as done. The side that finished first drops the connection while the other may still wait for the acknowledgement of its final frame, which the close overtakes and a lost acknowledgement never resends, so rounds whose exchange had succeeded failed with "Failed to close"; under 0.5% loss that failed Aster enrollment's policy syncs. Any other close code still fails. Tests: `net::close_tests` (the graceful case fails with the classification disabled). |
| 70 | none recorded | `SyncFinished` carries a failed sync's whole cause chain (`{err:#}`), not just the top-level message, which read "Failed to close connection1" with nothing about what failed. |
| 71 | none recorded | Split ranges in set reconciliation are answered from maintained bucket aggregates. A new table (`namespace-buckets-1`) partitions each namespace's records, in records-table order, into contiguous buckets of about 512 (`BUCKET_SIZE`), each keyed by its first record and holding a count and the XOR of its record fingerprints. Every write to the records table updates it in the same transaction, and it is rebuilt with the namespace fingerprint on open. `get_fingerprint`, `get_range_len` and the new `Store::get_nth_key` combine the buckets a range covers and read only the two it cuts through, O(N/B + B) instead of O(range). `process_message` computes the start index and pivots through them and collects a sub-range only when it is small enough to send. Messages are byte-identical to before. Per-session counters (rounds, ranges per round, range size bins, records hashed and read) are logged at debug as "set reconciliation summary". Before, a sync under live ingest walked and hashed every record of every split range at every level, about 10 times per record per sync; on portal-sync's 1M-file cell BLAKE3 was 14% of the receiver docs actor. Tests: `bucket_aggregates_track_random_ops_{memory,fs}`, `split_range_fingerprint_hashes_only_the_end_buckets`, `reconciliation_messages_match_the_walking_store`, `remove_replica_clears_bucket_rows`; debug builds cross-check every bucket answer against a scan. |
| 72 | none recorded | Reads stop committing, and stale remote entries skip signature verification. `get_many` and `get_many_vec` read the open write transaction (`QueryIterator` runs over an owned snapshot or the write transaction's borrowed tables) instead of taking a snapshot, which committed it: every query was a redb commit plus `fdatasync`. `get_many` collects up to `COLLECTED_QUERY_LIMIT` (4096) entries this way; only a larger result commits, to stream. `content_hashes` (blobs GC protect) still commits. `ranger::Store::would_insert` runs the newer-than-existing check that `put` makes; set reconciliation and `insert_remote_entry` run it before validation, so a duplicate or stale entry is dropped without verifying its two signatures (a stale entry with a bad signature reports `NewerEntryExists`). The sync summary adds entries received, stale, validated, rejected and inserted. Asked for by portal-sync (§M) after its 1M-file cell on 0.101.1028. |
| 73 | none recorded | Batch durable writes and a bounded replica-store page cache. `Doc::set_bytes_many_durable(author, entries)` (RPC `SetManyDurable`, appended last to the positional protocol enum) imports every value, runs one blob-store `sync_db`, inserts every record and runs one `flush_store` before replying, so a batch costs the two commits of one `set_bytes_durable`; no record of the batch can commit before every value's blob metadata. `Builder::redb_cache_size(bytes)` and `Store::persistent_with_cache_size(path, Option<usize>)` set redb's page cache (default unchanged, 1 GiB). Tests: `durable_set_many_crash` (a child hard-killed right after the call returns; every record and value present on reopen; fails with the final `flush_store` removed), `test_cache_size_bounds_the_page_cache` (redb `cache_metrics`, dev-only: a 256 KiB cache evicts and stays within its bound, the default does not evict). Asked for by portal-sync (§N, §O). |
| 74 | none recorded | Actions queued behind shutdown fail instead of waiting. The sync actor stops reading its action channel at `Shutdown`, but the channel keeps a queued action until every sender is gone and the handles outlive the actor, so a request enqueued between `Shutdown` and the actor's exit held its reply open and its caller never returned. The actor now closes the channel (later sends fail) and drains it, dropping each queued action and its reply. The race predates row 72, which made reads fast enough to land in the window routinely: portal-sync saw a policy read racing node shutdown hang its write-authority worker, so the worker never observed its subscription end. Tests: `actor::tests::an_action_queued_behind_shutdown_fails` (hangs without the fix), `tests/subscribe_shutdown.rs` (a subscription ends when its node shuts down, with and without reads in flight). |
| 77 | none recorded (`cb5973a`) | A durable batch that fails partway holds its inserted prefix's temp tags. In `doc_set_many_durable`, a failed `insert_local` or `flush_store` returned early and dropped the temp tags of the entries already inserted; those entries stay in the replica store and become visible at its next flush, so a sweep with a stale live set could collect their blobs. The inserted prefix now goes through `hold_until_protected` as on success. File: `src/api/actor.rs`. | Reported by portal-sync's rv03 review; any Aster caller of `set_bytes_many_durable` with GC enabled. | `cb5973a` | carried | Low conflict risk. Test: `tests/gc_publish_wedge.rs::a_failed_durable_batch_keeps_its_inserted_prefix_protected` (an empty second value fails the insert after the first; fails without the fix). |
| 78 | none recorded (`e3a4646`) | The default author file is written atomically, and an unreadable one names the recovery. `DefaultAuthorStorage::persist` wrote with a bare truncate-and-write; it now writes `default-author.tmp`, fsyncs it, renames it over the file and fsyncs the directory (unix). On load, an empty or unparseable file stops start-up with an error that says to write the author id back or delete the file (a new identity); no author is minted. File: `src/engine.rs`. | portal-sync §S: a kill mid-write left a 0-byte file on N2 and the daemon crash-looped for 12 days. | `e3a4646` | carried | Low conflict risk. Test: `tests/client.rs::test_default_author_empty_file_names_the_recovery`. |
| 80 | none recorded (`184c654`) | A transaction that only served reads is aborted instead of committed. Reads (`get_exact`, latest-per-author, the policy and peer getters, `load_replica_info`) go through `Store::tables()`, which opens a write transaction; the idle flush then committed it durably, so a node polling the store paid a commit and an fsync per pass. `TransactionAndTables` now tracks a dirty flag set by any mutable access, and `commit()` aborts a clean transaction. Files: `src/store/fs/tables.rs`, `src/store/fs.rs`. | portal-sync §U: 46 of 62 idle commits a minute came from Aster's enrollment reconcile pass reading the policy namespace. | `184c654` | carried | Low conflict risk. Test: `store::fs::tests::reads_never_commit` (fails without the dirty check). |
| 81 | none recorded (`bb41092`) | `DEFAULT_MAX_INLINE_VALUE_SIZE` is 2 KiB (was 1 KiB): entry values up to 2 KiB ride sync and gossip messages. Files: `src/protocol.rs`; tests that need an over-threshold value use 4 KiB. | Owner's threshold for inline entry values (Portal's are at most 427 B). | `bb41092` | carried | Keep the default below the gossip `max_message_size` (4096) minus the signed entry. |
| 82 | none recorded (`d1e55a1`) | redb 4.5 (was 4.1): fixes to crash recovery that could roll back or corrupt durable commits (4.2, 4.3), mid-commit error hardening, and bounded page-cache memory under writes (4.4). Same in iroh-blobs. File: `Cargo.toml`. | Durability. Bytes written per small blob unchanged in the iroh-blobs bench. | `d1e55a1` | carried | `redb_v3` stays for the v2-store migration. |
| 87 | `chore/blobs-0.104-gossip-0.102` (`378ba2e`, on `upgrade/iroh-docs-v0.101` at `7ebb66f`) | API moves for iroh-blobs 0.104 and iroh-gossip 0.102. `engine/gossip.rs`: iroh-gossip's `Event` is `#[non_exhaustive]` (upstream iroh-gossip #198), so the receive loop gains a catch-all arm that logs (rate-limited) and keeps the loop alive; `Lagged` (row 50) and the other known variants stay explicit. `tests/gc_publish_wedge.rs`: `gc_run_once` takes a third, protect argument (iroh-blobs upstream #240); the tests pass `None`, as they sweep with a stale live set on purpose. Files: `src/engine/gossip.rs`, `tests/gc_publish_wedge.rs` (and the dependency moves in `Cargo.toml`, rows 9 and 15). **0.101.1037 (iroh-gossip 0.103, irpc 1.0):** the gossip API is flat (`src/protocol.rs`, `src/engine.rs`, `src/engine/live.rs`, `src/engine/gossip.rs`, `src/engine/announce.rs`, `tests/*.rs`, `examples/setup.rs` and the README doctest import `iroh_gossip::{Event, Gossip, GossipReceiver, GossipSender, TopicId}`; the `iroh_gossip::api::*` and `net::*` paths are private upstream); irpc moves from 0.17 to 1.0 (`Handler::from_sender`, `irpc::noq::listen`; one irpc in the graph, and `irpc = { features = ["derive", "stream"] }` is named explicitly because iroh-gossip's `rpc` feature no longer enables `irpc/derive`, which feature unification had hidden); the tag listing is fallible (`tests/gc_publish_wedge.rs`, iroh-blobs #344); `tests/sync.rs` has a bounded tick loop for clippy's `for_unbounded_range` on rustc 1.100. | Builds against the forks Aster pins. A future gossip event must not end Docs live sync's receive loop. | `378ba2e` / `c710ed8`; `1ae41294f` (tests/sync.rs clippy) and `a67ea9df9` (gossip 0.103 and irpc 1.0) on `upgrade/iroh-docs-v0.101` (0.101.1037) | carried; carried onto 0.101.1037 (`aster-iroh-docs-v0.101.1037`) | Drop the catch-all only if upstream makes `Event` exhaustive again. |
| 88 | none recorded (`fd5b97f`) | A per-peer sync policy. `Engine::set_sync_policy` (and `Docs::set_sync_policy`) installs `Fn(NamespaceId, PublicKey, SyncDirection) -> bool`; the live actor asks it before accepting a sync request (a refusal answers `NotFound`, as for a namespace this node does not hold) and before dialling a peer to sync (a refusal skips the dial). `clear_sync_policy` restores the default, which accepts every peer that names a live namespace. Files: `src/engine/policy.rs`, `src/engine.rs`, `src/engine/live.rs`, `src/protocol.rs`; tests `tests/sync_policy.rs` (and `tests/util.rs` exposes the protocol handle). | Aster decides per peer which namespaces it reconciles: foreign peers only the namespaces their grant names, members only the bound namespaces their scopes reach. The namespace id stays the capability without a policy. | `fd5b97f` / `9fad662` | carried | Upstream has no per-peer accept hook; drop if one lands. |
| 89 | `fix/default-author-flush` (`1fecd33`, on `upgrade/iroh-docs-v0.101` at `56fdbce`) | `DefaultAuthor::set` commits the docs store (`flush_store`) before it writes the default-author file. Upstream's store batches writes, so a node killed with SIGKILL right after its first start could leave the file naming an author the store never committed, and the next start failed with the default author missing from the docs store. File: `src/engine.rs`; test `test_default_author_set_is_committed_before_the_file_names_it` in `tests/client.rs`. | A persistent Aster node killed with SIGKILL restarts (Aster issue #2); Aster's `durable_docs::a_node_killed_right_after_its_first_start_restarts` reproduces it. | `1fecd33` / `56fdbce`, version `d5b773d` | carried | Same batching root cause as upstream n0-computer/iroh-docs issue #78 (a different call). Stand-in for upstream PR #113 (moves the default author into the docs DB, removing the bug class); drop if #113 lands. |
| 90 | `feat/set-bytes-durable-as` (`55f51df`, on `upgrade/iroh-docs-v0.101` at `716d831`) | **Public API addition.** `Doc::set_bytes_durable_as(&Author, key, value)`: `set_bytes_durable` signed by an author the caller holds. The store is never asked for the author and never learns its secret: a new `ReplicaAction::InsertLocalAs` and `SyncHandle::insert_local_as` skip `get_author`, and the author table is untouched, in memory and in the file store. Import, `sync_db` barrier, insert (same timestamp rule, content handling and `LocalInsert` event as `InsertLocal`), `flush_store` and read-back are the `set_bytes_durable` sequence. `InsertLocal` and every existing path are unchanged. The request (`SetDurableAsRequest`, last `DocsMessage` variant) carries the secret, so it is for in-process clients and its `Debug` redacts the key. Files: `src/actor.rs`, `src/api.rs`, `src/api/actor.rs`, `src/api/protocol.rs`; tests in `tests/set_bytes_durable_as.rs`. | A root author held only in memory for a short publication session signs document entries without being imported (which persists it in `docs.redb`). Aster design `261202_shared-promotion-operation.md`, "Sidekick on ax's requests", item 1. | `55f51df` / `c5289c1`, version `5df16b6` (0.101.1038) | carried | Low conflict risk: additive, next to `SetDurable`. Preserve the three properties together: the signer is the explicit author, the store's author table never gains it (also across a file-store reopen), and the stored-author durable path is untouched. Tests: `explicit_author_entry_matches_the_stored_author_insert`, `the_explicit_author_is_never_stored`, `the_explicit_author_is_absent_after_reopening_a_file_store`, `the_stored_author_path_is_unchanged`. Mutation check: importing the author inside `InsertLocalAs` fails the two absence tests. |

Bookkeeping and documentation commits (not needed at runtime):

| Commits | Files | Purpose | Status |
|---|---|---|---|
| `87c1c00` (rc.1) | `.gitignore` | Ignores local `docs/aster/` internal notes. | Recorded in the rc.1 stack; current status not recorded. Optional. |
| `5acb0f3` (rc.1) | `Cargo.lock` | Resolves the Aster iroh/noq fork crates. Regenerated each wave. | carried in spirit (regenerated). |
| `00d1a3b9` | various | rustfmt hygiene; restores the fmt/clippy gates 0.101.4 skipped. | carried (released in 0.101.5). |
| `be04181` | `README.md` | Aster fork overview and contribution table. | Replaced by the `main` README preamble under the current model; if reused, refresh PR statuses. |

### Upstreamed or dropped

No iroh-docs patch has been upstreamed or dropped. Superseded releases (not patches): 0.101.2 (`c1987427`) shipped a defective row 20 and is superseded by 0.101.3; it was never published to the registry, and its tag stays in place.

### Closed security-review branches

These topic branches came from an April 2026 security review. The fixes from that review that held up were merged upstream, so these branches are not carried on the upgrade branch. They are kept for reference.

| Branch |
|---|
| `fix/bound-entry-key-size` |
| `fix/bound-mempublickeystore` |
| `security/hardening` |
| `security/lock-concurrency-safety` |
| `security/protocol-robustness` |
| `security/resource-bounds` |

## Porting to a new upstream release

Order across the iroh family: noq, then iroh, then the satellites in the Aster publisher's order: iroh-util, iroh-gossip, iroh-blobs (its rows need iroh-util's `ConnectionPool::retire`), this repository. This fork's `[patch.crates-io]` names every other fork by revision, so it is re-pinned last, and iroh-blobs is published before iroh-docs.

Before touching branches, read the upstream changelog and range from the previous base (the rc.1 port reviewed `v0.99.0..v0.100.0`), and decide for each row: keep, drop because upstream absorbed it, or rewrite. In particular: re-audit upstream's `PeerState::start_connect` for row 16; check the task joins for row 36 and `into_outcome` for row 37. Also decide whether to base on the release tag or on upstream `main` when `main` carries a relevant fix past the tag (in the rc.1 port upstream `main` was `fc89461`, one commit past `v0.100.0`: `fix(store): migrate redb 2.x tuple tables on open`).

Reapply order on the new base:

1. Row 9 (patch block, re-pointed at the new fork revs of iroh, noq, iroh-blobs, iroh-gossip, iroh-util), then regenerate `Cargo.lock`.
2. Rows 10, 11, 12, 13, 14, 15 (the 0.100-line stack, in order).
3. Row 16, then row 22 (stacked on it), then rows 20 and 21 together with them.
4. Rows 18, 19, 25, 36, 37.

```bash
git fetch --all --tags --prune
git push origin <upstream-tag>          # mirror the upstream tag (e.g. v0.101.1) to the forge
git switch -c upgrade/iroh-docs-v<upstream version> <upstream-tag>
# cherry-pick -x each row's commits in the order above
# version bump, only if the version rule requires it (Aster's registry has already
# served <upstream version> or higher in the series, as it has 0.101.0..0.101.7):
# set the crate to the next option E version (`1000 * (upstream_patch + 1) + n`), then
git commit -am "chore: release <published version>"
git push origin upgrade/iroh-docs-v<upstream version>
# do not tag yet: tag after the consumer trial (below)
```

Prefer `cherry-pick -x`; if a patch no longer applies, treat the "What" and "Conflict or porting notes" columns as the specification. Published `upgrade/*` branches and tags are never rewritten; a failed attempt is superseded by new commits and a new version (as 0.101.3 superseded 0.101.2).

An Aster-only fix on the current base is a topic branch, cherry-picked `-x` onto the current upgrade branch, followed by a version-bump commit to the next option E version (`1000 * (upstream_patch + 1) + n`) (as 0.101.6 and 0.101.7 were cut). A re-pin without a code change (row 9 only) is a commit on the current upgrade branch with no version bump, tagged `aster-iroh-docs-v<current version>-p<n>` after the consumer trial (as `aster-iroh-docs-v0.101.5-p2` was).

Validate in this repository, and re-run it whenever iroh, noq, iroh-blobs, iroh-gossip or iroh-util is re-pinned (re-pin this fork's own `[patch.crates-io]` to the same revs first):

```bash
cargo fmt --check
cargo clippy --all-features --all-targets -- -D warnings
cargo check --no-default-features
cargo test --all-features     # 118 tests incl. tests/sync.rs
```

How to validate `sync_redrives_known_missing_content_after_resync` (row 20): run the whole `sync` suite, not the single test, because concurrency is the variable that matters, and rely primarily on the deterministic unit tests, which pin every ordering in-process without timing. Repeating the single test in isolation (`cargo test --test sync <name>`) suppresses the failing ordering and is not evidence.

Gotcha when re-pinning: `cargo update -p iroh` alone can keep crates.io iroh and report the patches as unused; use `cargo update -p iroh --precise <version>` (with two iroh entries in the lock, `cargo update -p iroh@<old> --precise <new>`), or temporarily require the exact version and run `cargo update -p <crate>`. Update only the crates you name, and revert any unrelated lock churn.

Aster validation after updating pins, from the Aster repository root:

```bash
cargo fmt --check
cargo clippy --manifest-path bindings/python/rust/Cargo.toml -- -D warnings
cargo test -p aster_transport_core
cargo test -p aster --all-features
uv run maturin develop -m bindings/python/rust/Cargo.toml
uv run pytest tests/python/ -v --timeout=30
```

Tag only after the Aster consumer trial passes against these exact commits (tags cannot be moved):

```bash
git tag -a aster-iroh-docs-v<published version> -m "Aster iroh-docs v<published version>" <release commit>
git push origin aster-iroh-docs-v<published version>
# re-pin only: git tag -a aster-iroh-docs-v<current version>-p<n> -m "..." <re-pin commit>
```

Update `iroh-fork-manifest.toml` in the Aster repository (the only copy), and this ledger's Current release section on `main` (merge upstream `main` first).

Local checkouts: downstream workspaces with `[patch.crates-io]` path overrides into a local checkout (for example portal-sync) build whatever is checked out. After publishing, switch the local checkout to the released tag (for development, the upgrade branch, which can sit past the tag), and run at least one path-override consumer check (for example `cargo check --locked -p portal-cas` in portal-sync).

Before the current branch model, fork `main` mirrored upstream `main` and was reset to it on each port (`git reset --hard upstream/main`, `git push origin main --force-with-lease`). Under the current model `main` is upstream `main` plus one commit (README preamble and this ledger), refreshed with `git merge upstream/main`, and is never reset or force-pushed.

## History

### 0.101.1039-p5 (2026-12-15), current

Re-pin `c15b7c4431` to Iroh 1.7.1001-p2 (`e0ee9db02f`) and Noq 1.7.1003 (`71a6469cd`), iroh-util 3fe52ea014 (`-p12`), iroh-gossip c201a20ff3 (`-p10`) and iroh-blobs 0e7faf8fc1 (`-p5`), which carries two BBRv3 fixes (the application-limited marker is renewed after an ACK; the model updates once per complete ACK sample). Only the standalone patch block and lock changed. The suite passed (`cargo test --locked --all-features`: 219 passed, 0 failed, 6 ignored).

### 0.101.1039-p4 (2026-12-14)

Re-pin `3d77ea64e7` to Iroh 1.7.1001-p1 (`74f41d088a`) and Noq 1.7.1002 (`7f499557a`), iroh-util 0e701b4f71 (`-p11`), iroh-gossip 6852c92812 (`-p9`) and iroh-blobs cae5466dda (`-p4`), whose Retry integrity tag no longer needs RustCrypto `aes-gcm`. Only the standalone patch block and lock changed. The suite passed (219 passed, 0 failed).

### 0.101.1039-p3 (2026-12-14)

Re-pin `21cbfe9197` to Iroh 1.7.1001, Noq 1.7.1001 and the three re-pinned satellites, the iroh 1.7 wave. Only the standalone patch block and lock changed. The suite passed (219 passed, 0 failed).

### 0.101.1039-p2 (2026-12-10)

Re-pin `f7c32ad813` to Iroh 1.6.1002, Noq 1.6.1002 and the three re-pinned satellites, the post-quantum key-exchange wave. Only the standalone patch block and lock changed.

### 0.101.1039-p1 (2026-12-05)

Re-pin `f8f2e1eea1` to the Iroh and Noq 1.6 wave. Only the standalone patch block and lock changed.

### 0.101.1039: restart-content and engine-shutdown fixes (2026-12-03)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1039` | `ba324fbb5e567566450c425fd01311bf5627401c` | `upgrade/iroh-docs-v0.101` |

- **0.101.1039** (`ba324fbb`): `fix/restart-missing-content` (`35c95a16`, `-x`) records the stored entries whose content is missing when a namespace starts syncing (`missing_hashes` was memory-only, so a restarted replica never re-fetched; aster's `docs_content_repair` test fails without it) and `fix/engine-shutdown-ends-downloads` (`0906997`, `-x`, stacked) makes `LiveActor::shutdown` abort and join download tasks, call `downloader.shutdown()`, and makes `Engine::shutdown` idempotent. Requires iroh-blobs 0.105.1002 (the downloader-shutdown fix). Full suite `--all-features` 149 + 7 + 1 + 1 green.

### 0.101.1038-p4: re-pin onto iroh 1.5.1003-p1 (2026-12-03)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1038-p4` | `6fd3b49ed689ae2b9bf0a489c3495f460ec8ca0c` | `upgrade/iroh-docs-v0.101` |

- **p4** (`4e6b3d9b`): re-pin only, to iroh `e3d62a07` (1.5.1003-p1) and noq `c61de27d9` (1.5.1003) — the 2026-12-03 ring-removal wave (defaults on aws-lc-rs). No source change; suite green on the re-pinned stack. Consumer-trial caveat: the tag is suite-qualified, not consumer-trial-qualified (see the iroh fork's 1.5.1003 entry).

### 0.101.1038 (2026-12-02)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1038` | `5df16b6eca0a18e3db01840d2e89dbf41ebdf185` | `upgrade/iroh-docs-v0.101` |

- **2026-12-02, `aster-iroh-docs-v0.101.1038`** (`5df16b6`): row 90, `Doc::set_bytes_durable_as`. A code change, so a new version: `c5289c1` (cherry-pick of `55f51df`, topic `feat/set-bytes-durable-as`) and `5df16b6` (release 0.101.1038, `Cargo.toml` and lock). Built on `716d831` (the 0.101.1037-p1 re-pin), so the iroh, noq, iroh-blobs, iroh-gossip and iroh-util pins are those of 0.101.1037-p1. Validation: `cargo test --all-features` 0 failed (lib 149 passed, 1 ignored; `tests/set_bytes_durable_as.rs` 4 passed); clippy `-D warnings` (all features, all targets) passes; a mutation that stores the author fails two of the four new tests. Aster consumer trial (aster-rpc-internal `a181d7f5`): the workspace builds (all targets), and the core docs (15) and enrollment (68) and facade docs and enrollment (140) tests pass. For Aster's L6, a memory-only root author for root publication.

### 0.101.1037 (2026-11-24)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1037` | `013ef462322237fb1245a3c4aeb1d1e4096081fc` | `upgrade/iroh-docs-v0.101` |

- **2026-11-24, `aster-iroh-docs-v0.101.1037`** (`013ef462`): the 2026-11-24 fork-pin wave (noq/iroh 1.5.0, iroh-blobs 0.105, iroh-gossip 0.103). A code change, so a new version: three commits, `1ae41294f` (`tests/sync.rs` clippy), `a67ea9df9` (gossip 0.103 and irpc 1.0 moves, README doctest: row 87) and `013ef4623` (release 0.101.1037 with the `[patch.crates-io]` block, row 9, and the lock). The lock also moved `n0-error` 1.0.0 to 1.0.3 because irpc 1.0 requires it. Upstream has no iroh-docs release after v0.101.0, and none of the 48 rows overlaps an upstream change. Validation: `cargo test --all-features` 214 passed, 0 failed, 6 ignored (the trial's figure, README doctest included); clippy `-D warnings` (all features, all targets) passes; `cargo check --no-default-features --lib` passes; one copy each of iroh, iroh-base, iroh-relay, iroh-dns, noq, noq-proto and noq-udp, plus one iroh-blobs, iroh-gossip and iroh-util; `patch.unused` 0; no crates.io iroh or noq. Mixed-version smoke test (1.4 against 1.5 nodes): docs sync of a small inline value and a 16 KiB blob-path value passed in both directions, with either side as creator.

### 0.101.1036 (2026-11-23)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1036` | `d5b773dcc6e6cf7a926f27bce846af394d6e34b8` | `upgrade/iroh-docs-v0.101` |

- **2026-11-23, `aster-iroh-docs-v0.101.1036`** (`d5b773d`): row 89 (default author committed before its file names it; `56fdbce` is the cherry-pick of `1fecd33`); `d5b773d` sets the version. Validation: `cargo test --test client default_author` 4 passed; Aster's reproduction and docs suites green on this pin.

### 0.101.1035-p1 (2026-11-10)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1035-p1` | `34b90850074acca44b4bed2ecf072ecf87ac8874` | `upgrade/iroh-docs-v0.101` |

- **2026-11-10, `aster-iroh-docs-v0.101.1035-p1`** (`34b9085`): re-pin only (row 9; "build: re-pin noq 1.4.1002 and iroh 1.4.2003"), the "vpn-paths" wave. iroh, iroh-base and iroh-relay `9ba1447d` to `370b54434` (1.4.2003); noq, noq-udp and noq-proto `379f73677c` to `4e193fb2d` (1.4.1002); iroh-util to `f91c1f97`, iroh-gossip to `6d13a652`, iroh-blobs to `86ef7da0`. No code or version change; the crate stays 0.101.1035. Validation: `cargo test` main suite 149 passed (1 ignored), 0 failed.

### 0.101.1035 (2026-11-10)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1035` | `9fad662ca009605242b5c3d5d2d1ec94749f4478` | `upgrade/iroh-docs-v0.101` |

- **2026-11-10, `aster-iroh-docs-v0.101.1035`** (`9fad662`): row 88 (per-peer sync policy); `9fad662` sets the version. Validation: full local suite and clippy green.

### 0.101.1034 (2026-11-09)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1034` | `67a4b46ab658f202e7f98099838c576824dcf543` | `upgrade/iroh-docs-v0.101` |

- **2026-11-09, `aster-iroh-docs-v0.101.1034`** (`67a4b46`), the iroh-family upstream wave: `c710ed8` moves to iroh-blobs 0.104.2001 (`da34ac02`), iroh-gossip 0.102.1001 and iroh-util 0.7.1001 (`bfef8edb`) with row 87's API moves (rows 9, 15, 43, 50 touched); `8ad3a7c` re-pins iroh-gossip to its final 0.102.1001 commit `39a2ed2c`; `67a4b46` sets the version. The lock follows by named packages only (bao-tree 0.16 to 0.17 with blobs 0.104). Validation at the pinned commit, 3 runs: `cargo test --locked --all-features` 211 passed each run (lib 149, 1 ignored; sync 27, 3 ignored; the rest as in 0.101.1033), clippy `--all-features --all-targets -D warnings` clean, fmt clean on the patched files.

### 0.101.1033 (2026-11-08)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1033` | `7ebb66ff656465dcee75445fa27127dc838a4fd0` | `upgrade/iroh-docs-v0.101` |

- **2026-11-08, `aster-iroh-docs-v0.101.1033`** (`7ebb66f`): rows 80 (reads never commit), 81 (2 KiB inline default) and 82 (redb 4.5); re-pins iroh-blobs to `3208a99e` (0.103.2004, redb 4.5) and iroh-gossip to `4e280690` (0.101.1003, idle topics set no periodic timers). Validation: full local suite green.

### 0.101.1032 (2026-11-08)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1032` | `5d4272115367a37dac7bfad60cc655464cf08abe` | `upgrade/iroh-docs-v0.101` |

- **2026-11-08, `aster-iroh-docs-v0.101.1032`** (`5d42721`): rows 77 (a failed
  durable batch holds its inserted prefix's temp tags) and 78 (atomic default
  author file, recovery named on an unreadable one); re-pins iroh-blobs to
  `275c207e` (0.103.2003, zstd 0.14.3 floor, iroh-blobs row 79). Validation:
  full local suite green.

### 0.101.1031 (2026-11-07)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1031-p2` | `953479f19e065b9bb19def5c2f1d50df20b0a377` | `upgrade/iroh-docs-v0.101` |

- **2026-11-07, `aster-iroh-docs-v0.101.1031-p2`** (`953479f`): re-pin only, the
  fork's `[patch.crates-io]` iroh-blobs to `e7937c99` (0.103.2002: group commit
  and the merged `blobs-1` row, iroh-blobs rows 75 and 76). Cargo.toml and
  Cargo.lock only; the crate source is unchanged. Validation: full local suite
  green.

- **2026-11-07, `aster-iroh-docs-v0.101.1031-p1`** (`5ebaecf`): re-pin only, the
  fork's `[patch.crates-io]` iroh-blobs to `d5116409` (0.103.2001: the same
  code as 0.103.14, renumbered into the fork patch space because 0.103.14 was
  never published). Cargo.toml and Cargo.lock only; the crate source is
  unchanged. Validation: full local suite green, `--locked`.

- **2026-11-07, 0.101.1031** (`5df8c9c`, tag `aster-iroh-docs-v0.101.1031`):
  row 74 (`39be090`), actions queued behind shutdown fail instead of waiting.
  Reported by portal-sync (two daemon tests hung on 0.101.1029; both pass
  10/10 on 1029 with this fix). Validation: full local suite green (207
  tests), fmt and clippy clean.

### 0.101.1030 (2026-11-07)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1030-p1` | `474bc1f114c4b0a8b797910866a9eb116137489c` | `upgrade/iroh-docs-v0.101` |

- **2026-11-07, `aster-iroh-docs-v0.101.1030-p1`** (`474bc1f`): re-pin only, the
  fork's `[patch.crates-io]` iroh-blobs to `750b04f3` (0.103.14, rows 39 and 40
  there), so the suite runs against the blobs Aster ships. Cargo.toml and
  Cargo.lock only; the crate source is unchanged. Validation: full local suite
  green (205 tests), `--locked`.

- **2026-11-07, 0.101.1030** (`5837359`, tag `aster-iroh-docs-v0.101.1030`):
  row 73 (`0e1ab16`), batch durable writes with one commit per store and a
  configurable replica-store page cache. Also `1cae9dc`, a test that reads of
  the open write transaction match a committed snapshot across query shapes
  (row 72's contract). Asked for by portal-sync (§N, §O). Validation: full
  local suite green (205 tests across 15 suites), fmt and clippy clean.

### 0.101.1029 (2026-11-06)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1029` | `e3dd9dcb0ad89baaf3cda26fed1eb592308879de` | `upgrade/iroh-docs-v0.101` |

- **2026-11-06, 0.101.1029** (`e3dd9dc`, tag `aster-iroh-docs-v0.101.1029`):
  row 72 (`ad187fa`, `1ae8b65`), queries read the open write transaction
  instead of committing it; remote entries that would not be inserted are
  dropped before signature verification; per-sync entry counters. Asked for
  by portal-sync (§M) after its 1M-file cell on 0.101.1028. Validation: full
  local suite green (145 lib plus integration and doc), fmt and clippy clean.

### 0.101.1028 (2026-11-06)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1028` | `d03a9c3bb2dc328e18dbd6b475278d793e27644d` | `upgrade/iroh-docs-v0.101` |

- **2026-11-06, 0.101.1028** (`d03a9c3`, tag `aster-iroh-docs-v0.101.1028`):
  row 71 (`7fd0201`), split-range fingerprints, lengths and offsets come
  from maintained bucket aggregates. Asked for by portal-sync after its 1M-file
  cell on 0.101.1027. Validation: full local suite green (143 lib plus
  integration and doc), fmt and clippy clean; reconciliation messages
  byte-identical to the walking store; mutation-checked.

### 0.101.1027 (2026-11-06)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1027` | `0f14e7ef455309a8f5f56c644243c221ba1b41ee` | `upgrade/iroh-docs-v0.101` |

- **2026-11-06, 0.101.1027** (`0f14e7e`, tag `aster-iroh-docs-v0.101.1027`,
  option E, `n = 27`; 0.101.1026 at `8898c46` was pushed but never tagged or
  consumed): row 69 (`fc30f11`), a graceful peer close completes the closing
  phase; row 70 (`bbf843b`), failed syncs report their cause chain. Found by
  Aster's netem sweep of the enrollment suites. Validation: full local suite
  green (195 tests), fmt and clippy clean; Aster consumer trial on linbox
  under load and loopback loss.

### 0.101.1025 (2026-11-06)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1025` | `0f14e7ef455309a8f5f56c644243c221ba1b41ee` | `upgrade/iroh-docs-v0.101` |

- **2026-11-06, 0.101.1025** (`1a50fb1`, tag `aster-iroh-docs-v0.101.1025`,
  option E, `n = 25`; 0.101.1024 at `2dca7a4` was pushed but never tagged
  or consumed): two bugs found by Aster's loopback netem sweep. Row 67
  (`0154dd4`): a deletion marker outranks older entries synced back to it;
  a late joiner held a prefix-deleted key because the writer had taken it
  back from a peer that synced before seeing the delete. Row 68 (`9c0a8a1`):
  a failed content download is retried with backoff; a joining peer never
  read a record whose content download failed once. Validation at the
  pinned commit: full local suite green (136 lib + integration + doc), fmt
  and clippy clean, both new tests fail with their fix disabled. Aster
  consumer trial: pin bump in `aster-rpc-internal` main.

### 0.101.1023 (2026-11-05)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1023` | `c8fb2f074c2462bf34b1d1f6af519830a14b33c9` | `upgrade/iroh-docs-v0.101` |

- **2026-11-05, 0.101.1023** (`c8fb2f0`, tag `aster-iroh-docs-v0.101.1023`, option E,
  `n = 23`): portal-sync's §J ask. Row 66 (`d13a4ec`): `entries_since` pages
  in O(`limit`) index rows; removed records drop their touch rows;
  `remove_replica` no longer leaks key-index rows. Validation at the pinned
  commit: full local suite green (133 lib + 57 integration + doc), fmt and
  clippy clean, 1M-record acceptance test green in release. Aster consumer
  trial: pin bump in `aster-rpc-internal` main as `07ed85b6`, with
  `get_exact_entry` and by-key queries (`6191e833`, `af121f65`); core,
  facade and FFI suites (nextest), Python, and Go/.NET/Java/TS docs tests
  green locally.

### 0.101.1022 (2026-11-04)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1022` | `5536fe8bdcc3bde580cb529e052a27b311ee6f80` | `upgrade/iroh-docs-v0.101` |

- **2026-11-04, 0.101.1022** (`5536fe8`, tag `aster-iroh-docs-v0.101.1022`, option E,
  `n = 22`): peer review of 0.101.1021. Row 65 (`c6b0732`): rebuild the
  namespace fingerprint before registering the replica open, so a failed
  rebuild leaves the namespace fully closed instead of half-open until
  restart. Row 63 gained the measured open-scan cost note (1M records,
  p50 322 ms). Validation at the pinned commit: full local suite green
  (130 lib + 57 integration + doc), fmt and clippy `--all-features
  --all-targets -D warnings` clean. Aster consumer trial: pin bump in
  `aster-rpc-internal` main as `7fc2132c`, released as Aster v0.3.1866
  (`b0a93cab`). Candidate run 595 green (core suites included).

### 0.101.1021 (2026-11-04)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1021` | `7fff16b9abb27d5fe1ba6f61d16ddc496e31a817` | `upgrade/iroh-docs-v0.101` |

- **2026-11-04, 0.101.1021** (`7fff16b`, tag `aster-iroh-docs-v0.101.1021`, option E,
  `n = 21`): closes the review follow-ups on the 0.101.1020 wave. Row 62
  (`12655cd`): <64-byte record identifiers rejected at decode instead of
  panicking the docs actor on a crafted range endpoint. Row 63 (`4902348`):
  the namespace fingerprint is rebuilt from the records table once per replica
  open, bounding silent aggregate drift to one process lifetime. Row 64
  (`833cd6f`): debug-asserts that carried inline value bytes name the entry's
  hash and length, and documents the subscriber contract. Validation at the
  pinned commit: fork_compat green (its suite, `cargo test --locked
  --all-features`), a local `cargo test --all-features` 187 passed, 4 ignored
  (185 + the two new tests); clippy `--all-features --all-targets -D warnings`
  and fmt clean. Aster consumer trial: pin bump in `aster-rpc-internal` main
  as `12affb30`, released as Aster v0.3.1860 (`3214d607`). The wave's first
  promote (v0.3.1859) failed `publish-native-stack.py`'s BOM-drift gate — the
  publisher table still listed 0.101.1020 — fixed before re-release, and the
  v0.3.1860 promote published 0.101.1021 with the full Aster artifact set.
  Candidate runs 591/593 green (core suites included); fork_compat green at
  the pinned commit.

### 0.101.1020 (2026-11-04)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1020`, `-p1` | `10103440993eb4722a37ba9b56ec4cc83abf1094` | `upgrade/iroh-docs-v0.101` |

- **2026-11-04, 0.101.1020** (`1010344`, tags `aster-iroh-docs-v0.101.1020` and `-p1`): the
  \u00a7G + \u00a7H wave on top of 0.101.1019. Row 59 (`b021ab5`): whole-namespace
  `get_fingerprint` answers from the maintained aggregate, O(1) per session.
  Row 60 (`c2824d0`, `8619a26`): upstream cherry-picks #117 (cross-namespace
  content-leak clamp) and #119 (untrusted range bounds). Row 61 (`3dc3350`):
  carried inline values to the live announce (drops the live-actor blob read).
  The version bump itself (option E, `n = 20`) follows a first
  publication attempt at the unchanged 0.101.1019, which the registry's
  BOM-drift guard refused (`publish-native-stack.py`: registry versions are
  immutable). The `aster-iroh-docs-v0.101.1019-p1` tag created on that attempt
  marks the same code at the unchanged version; it is superseded and left in
  place. The `-p1` re-pin rewrites the four §G/§H commits above with identical
  trees: #117's cherry-pick body dropped an upstream reviewer comment naming
  Claude Code; the published 0.101.1020 crate source is byte-equal to the
  `-p1` line's (the 0.101.1020 tag stays on the original commit — tags are
  immutable). Validation at the pinned commit: fork_compat suite for this fork
  (`cargo test --locked --all-features`), 185 passed, 4 ignored; clippy
  `--all-features --all-targets -D warnings` and fmt clean. Aster consumer
  trial: pin bump in `aster-rpc-internal` main (released as Aster
  v0.3.1856; `aster_transport_core` suite and fork_compat green at the
  pinned commit).

### 0.101.1019 (2026-11-03)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1019` | `e400fb00227457a1255f3b4cee1e3dfddd41685a` | `upgrade/iroh-docs-v0.101` |

- **2026-11-03, 0.101.1019** (`e400fb0`, tag `aster-iroh-docs-v0.101.1019`): the
  i-stall-hardening wave. Row 57 (`fix/i-stall-hardening`, `75a9d72`, the same
  commit on the topic and integration branches): the announcer task and the
  control/data channel split, from the §I bench
  (`_internal/docs/aster-rpc/261103_i-bench-deadlock.md`). The rest of the wave
  is gossip re-pins: a pin to the gossip fix-branch rev (`2c2cc98`), then the
  0.101.1002 re-pins (`c4cfc63` → `d2e14fb3`, `ab3d1cf` → `7f8bbbca`, `e400fb0`
  → `602bbb71`; gossip rows 55, 56 and 58), with the version bump (`0be65ed`,
  option E, `n = 19`) between them. The tag names the last re-pin; nothing at
  `0be65ed` was tagged or published. No source change beyond row 57. Validation
  at the pinned commit: `cargo test --locked --all-features` 178 passed, 4
  ignored; clippy `--all-features --all-targets -D warnings` and fmt clean.
  Aster consumer trial: fork_compat suites green at the pinned commit; Aster
  local suites green on the re-pinned tree (`aster_transport_core`, `aster`,
  build.sh, Python 1620).

### 0.101.1018 (2026-11-01)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1018` | `4205355d31a6bccc87d1db0d4cd23208fc10f6d5` | `upgrade/iroh-docs-v0.101` |

- **2026-11-01, 0.101.1018** (`ffda84e`, tag `aster-iroh-docs-v0.101.1018`): the
  portal-sync batch — rows 52 (§E namespace fingerprint/sequence/replay, from
  `feat/namespace-introspection`), 53 (the round-3 flush ask: `doc_set_durable`
  flushes the document record, from `fix/durable-set-record-flush`) and 54 (§F
  inline values in sync and gossip messages, from `feat/inline-values`),
  landed directly on the integration branch in that order. The patch block is
  unchanged from 0.101.1013-p1. Option E, `n = 18`.
- **2026-11-01, review fixes before tagging** (`ffda84e`, then `42602d7` —
  the pinned commit; the tag names it, not the earlier `374d8ed` or the
  version-bump `ce860fd`, which the inline-values wire change landed after):
  gossip imports
  an inline value only after size/hash validation and only on demand
  (PutValue on a values topic, pending-values cache), so an invalid value
  writes no blob; the inline wire format is negotiated over a new ALPN
  protocol (`/iroh-sync/2`), dialing with Inline first and falling back to
  the legacy format with mixed-version peers; HLC rejects compute their
  deferred re-sync delay from the clock's `max_future_shift`, so retries
  happen once the timestamp can pass validation instead of hot-looping;
  rejected entries are capped per exchange (retry-bearing preferred,
  truncation counted), deferred re-syncs dial the offerers, and a lagged
  gossip subscription re-joins with neighbor bootstrap; introspection reads
  go through the open transaction (a snapshot commits batched writes), the
  sequence index keeps one touch row per record key, and `entries_since`
  takes a page limit. `42602d7` adds the cross-replica witness: two replicas
  synced over the network converge on the same fingerprint. `d9055d3`
  de-flakes `gossip_lag_resubscribes_and_resyncs` (the two concurrent
  start_sync dials could resolve as one completed round and deadlock the
  initial wait; the final count raced the repair round's queued inserts):
  the second initial round is awaited explicitly and the count is a bounded
  convergence wait. `4205355` exposes `Docs::sync` (the engine's `SyncHandle`)
  for direct store enumeration, so a GC-off Aster node's manual sweep can seed
  its `live` set from the docs engine's content hashes. Suite: 178 passed,
  4 ignored; clippy/fmt clean.

### 0.101.1017 (2026-11-01)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1017` | `258358e15829fe7f5e9ed7b2c6220ec04395476b` | `upgrade/iroh-docs-v0.101` |

- **2026-11-01, 0.101.1017** (`258358e`, tag `aster-iroh-docs-v0.101.1017`): `fix/hold-publish-tag-until-protected` cherry-picked with `-x` from `f70f78a`. Row 51: the §D ask from portal-sync's aster-request.md (blobs-GC deletes freshly published entries). The patch block is unchanged from 0.101.1013-p1. Option E, `n = 17`. Aster trial: local suites green on the re-pinned tree
(`aster_transport_core` 673, `aster` 2019, Python 1616, clippy/fmt clean,
fork_compat green). The release ran as Forgejo run 352 on commit `60518734`
(`test(it): gate capture_log helpers on their consumers' features`, the only
Aster change after the re-pin: preflight's clippy-coordination graph flagged
the shared test subscriber's helpers as dead code under a graph without
`enrollment`+`docs`), and went green with the whole suite — linux 351, release
352, advisories 353.

### 0.101.1016 (2026-11-01)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1016` | `c8d006e8860fbb0b2c2de63d6ae5556961c8ad4e` | `upgrade/iroh-docs-v0.101` |

- **2026-11-01, 0.101.1016** (`c8d006e`, tag `aster-iroh-docs-v0.101.1016`): `feat/future-shift-tolerance`, `feat/observable-repairable-rejects` and `fix/lagged-resubscribe-resync` cherry-picked with `-x` (`b4c46f6`, `e61db46`, `ff98698`), then the version bump (`c8d006e`). Rows 48-50: the B-2/B-3/C asks from portal-sync's aster-request.md. The patch block is unchanged from 0.101.1013-p1. Option E, `n = 16`. Aster trial: local suites green on the re-pinned tree (`aster_transport_core` 518, `aster` 2034, Python 1616); the release carrying it ran as Forgejo run 352 on commit `60518734` and went green (linux 351, release 352, advisories 353).

### 0.101.1015 (2026-10-29)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1015` | `2bef0729007d5ca464f0be10bc570811e1f65a1c` | `upgrade/iroh-docs-v0.101` |

- **2026-10-29, 0.101.1015** (`2bef072`, tag `aster-iroh-docs-v0.101.1015`): `fix/sync-inactivity-timeout` cherry-picked with `-x` (`602c0d7`), then the version bump (`2bef072`). Aster trial: candidate run 336 on Aster `15dc5dce`, green.

### 0.101.1014 (2026-10-28)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1014` | `1bb963754fdf2f03b657b69b5539933d3541eb14` | `upgrade/iroh-docs-v0.101` |

- **2026-10-28, 0.101.1014** (`1bb9637`, tag `aster-iroh-docs-v0.101.1014`): `feat/clock-source` cherry-picked with `-x` (`967f750`, then `1bb9637`), with the version bump (`d96d3d6`) between them; nothing at `d96d3d6` was tagged or published. Row 46: pluggable `Clock`. The patch block is unchanged from 0.101.1013-p1. Option E, `n = 14`.

### iroh 1.4.2002 and noq 1.4.1001 re-pin (2026-10-28)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1013-p1` | `39164c2cfe5a385add8fb0edb27737ba387749ab` | `upgrade/iroh-docs-v0.101` |

- **`aster-iroh-docs-v0.101.1013-p1`** (`39164c2c`): re-pin only (row 9), no source change, crate stays 0.101.1013 and is not republished. iroh, iroh-base and iroh-relay → `9ba1447d` (Aster iroh 1.4.2002); noq, noq-udp and noq-proto → `379f73677c` (Aster noq 1.4.1001); iroh-blobs → `825b70e8` (`aster-iroh-blobs-v0.103.12-p4`); iroh-gossip → `c3dea9a3` (`aster-iroh-gossip-v0.101.1-p7`); iroh-util → `b28211ec` (`aster-iroh-util-v0.6.3-p7`). Only Cargo.toml's `[patch.crates-io]` and Cargo.lock change. Validation: `cargo test --locked --all-features`, 136 passed, 0 failed (4 ignored); clippy `--all-features --all-targets -D warnings` and `cargo fmt --check` clean. The earlier commit `2ff4ef7c` (iroh `34ad5b11`, noq 1.4.3) was superseded by `39164c2c` before tagging, because noq's version moved from 1.4.3 to 1.4.1001 under the fork version rule (option E); nothing at it was tagged or published.

### 0.101.1013 (2026-10-27)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1013` | `291471c04077592027d7c92503070f4a344ab692` | `upgrade/iroh-docs-v0.101` |

- **2026-10-27, 0.101.1013** (`291471c`, tag `aster-iroh-docs-v0.101.1013`): `fix/content-ready-before-insert` cherry-picked with `-x` (`6f8d526`), then the version bump. Row 45: a relayed entry fetches its content from a neighbor whose `ContentReady` was handled first. Option E, `n = 13`.

### iroh 1.4.2001 re-pin (2026-10-25)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1012-p2` | `35226e6eb680a65e0c588254cc53a885d9c0bb48` | `upgrade/iroh-docs-v0.101` |
| `v0.101.0` | `aster-iroh-docs-v0.101.1012-p1` (pinned the superseded iroh 1.4.1, never published) | `d7a10818dc200c48324f64e0a2fe57b277a56b16` | `upgrade/iroh-docs-v0.101` |

- **`aster-iroh-docs-v0.101.1012-p2`** (`35226e6e`): re-pin only, to iroh `0739c259` (`aster-iroh-v1.4.2001`), the same iroh source as `aster-iroh-docs-v0.101.1012-p1` published under the fork version rule; the iroh 1.4.1 commit `aster-iroh-docs-v0.101.1012-p1` pinned was tagged but never published. Suite re-run at the new commit, all passed.
- **`aster-iroh-docs-v0.101.1012-p1`** (`d7a10818`): re-pin only, to iroh `68b684ea` (`aster-iroh-v1.4.1`: the port onto upstream 1.4.1 and row 44, the net report no longer waiting 3 s on an IPv6 path that drops UDP), and its re-pinned siblings. Only Cargo.toml's `[patch.crates-io]` and Cargo.lock change; the crate is not republished. Validation: `cargo test --locked --all-features`, lib 97 passed, integration and doc tests all passed.

### 0.101.1012 (2026-10-24)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1012` | `f1228b44cd1a9d8aca92ec4181f7b5d843e5ee78` | `upgrade/iroh-docs-v0.101` |

- **2026-10-24, 0.101.1012** (`f1228b4`, tag `aster-iroh-docs-v0.101.1012`): `fix/gossip-cancelled-task-spin` fast-forwarded (`870a36b`), then the version bump. Row 43: a gossip receive loop cancelled outside `quit` no longer makes the live actor spin. Option E, `n = 12`. 0.101.1011 was tagged but never published; this release supersedes it.

### 0.101.1011 (2026-10-24)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.1011` | `caaa93bb7e49ce5f4acb38303a60317b23a69bed` | `upgrade/iroh-docs-v0.101` |

- **2026-10-24, 0.101.1011** (`caaa93b`, tag `aster-iroh-docs-v0.101.1011`): `fix/sync-finished-after-takeover` cherry-picked `-x` as `faa2777` (test) and `057930a` (fix), then the version bump. Row 42: a completed exchange is reported even when it no longer owns its state slot. First publication under option E: upstream `v0.101.0` has patch 0, so `P = 1000 * (0 + 1) + n`, and `n = 11` because this is the eleventh Aster release on `v0.101.0` (0.101.1 to 0.101.10 before it; `n = 1` would have been legal too, but a counter that restarts hides that history). 0.101.1011 is absent from crates.io and from Aster's registry. The old numbers stay as published; all are below 0.101.1011, so caret requirements still resolve upward. Validation on `caaa93b` (`cargo test --locked --all-features`, all green): lib 96, client 5, durable_set_crash 1 (1 ignored), gc 1, sync 27 (3 ignored), sync_alreadysyncing_tiebreak 1, sync_alreadysyncing_wedge 1, writer_allowlist 1, doc 1; the topic's clippy, fmt and loop results are in row 42. Aster consumer trial: see the Aster re-pin commit. Consumer trial: Aster `scripts/ci/fork_compat.sh --fork iroh-docs` passed against Aster `6f039376` (2026-10-24); `publish-native-stack.py check` verified the package.

### noq 1.4.2 re-pin (2026-10-22)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.10-p2` | `22bb66684587ea990eb2fc9ccb6ec5ed1b139dd0` | `upgrade/iroh-docs-v0.101` |

- **0.101.10-p2** (`22bb6668`): re-pin only (row 9). iroh `41ec78b1` → `91a92aa0` (1.4.0-p2); noq `13dcb5b7` → `a3c70b7a` (1.4.2, incremental BBRv3 packet history); iroh-blobs `5e1f4a6f` → `63ec9fc4` (0.103.12-p1); iroh-gossip `a45ab096` → `0de88183` (0.101.1-p4); iroh-util `8c7947b6` → `c9b91fce` (0.6.3-p4). Only Cargo.toml's `[patch.crates-io]` and Cargo.lock; the crate stays 0.101.10 and is not republished. Validation (`cargo test --locked --all-features`): 132 passed, 4 ignored (lib 94, client 5, durable_set_crash 1, gc 1, sync 27, tiebreak 1, wedge 1, writer_allowlist 1, doc 1); clippy `--all-features --all-targets -D warnings` and fmt clean.
- The 0.101.10-p1 tag below was created after its consumer trial (it is no longer pending).

### Native wave (2026-10-22)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.10-p1` | `03c44cd4a1c5ae1fccca557da0e2f942440731b1` | `upgrade/iroh-docs-v0.101` |

- No upstream iroh-docs release and no source change; the crate stays 0.101.10 and is not republished. The wave moves noq to 1.4.1 (BBRv3 probe fixes and BBRv3 as the default controller, receive-buffer compaction, a non-zero pacing delay), iroh-blobs to 0.103.12 (the downloader's stall clock stops while an attempt waits on local work), and Salvo to 1.0.6 on the Noq backend; this fork only re-pins.
- **2026-10-22, 0.101.10-p1** (`03c44cd4`, tag `aster-iroh-docs-v0.101.10-p1` after the consumer trial): re-pin only (row 9), in two commits. `c5dda393` moves iroh, iroh-base and iroh-relay `261ad623` → `41ec78b1` (1.4.0-p1); noq, noq-udp and noq-proto `535bd884` → `13dcb5b7` (1.4.1); iroh-blobs `1ec44e44` → `6f6b4195` (0.103.11 re-pin); iroh-gossip `5fde770e` → `a45ab096` (0.101.1-p3); iroh-util `a90ea88d` → `8c7947b6` (0.6.3-p3). `03c44cd4` then moves iroh-blobs to `5e1f4a6f` (0.103.12). Each touches only Cargo.toml's `[patch.crates-io]` and Cargo.lock. Validation on each commit: `cargo test --locked --all-features` 132 passed, 4 ignored (lib 94, client 5, durable_set_crash 1, gc 1, sync 27, tiebreak 1, wedge 1, writer_allowlist 1, doc 1); `tests/sync.rs` 27/27 on five further runs at `c5dda393`; clippy `--all-features --all-targets -D warnings` and fmt clean. Aster consumer trial on branch `wt/native-wave`: `aster_transport_core` 458 passed; `aster` with `rpc,binding-support,otel,health,expose` 628 passed, 8 ignored (the `it` binary 379, including the blob, docs and expose modules); `connect_*` and `expose_*` targets 49 of 50 (one timing failure in `connect_gates`, 0 in 30 reruns); `aster-expose` 55; `aster-transport-salvo` 34; `aster_transport_ffi` 342; workspace clippy `-D warnings`, fmt and cargo-deny clean.
- The bootstrap pin line above had drifted (it still named `ebb13bc3`, 0.101.7-p1); it now names this commit.

### 1.4.0 wave (2026-10-21)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.10` | `27b970589917c4b341514d7047646d810a4a5cb0` | `upgrade/iroh-docs-v0.101` |

- No upstream iroh-docs release after `v0.101.0`, so no port.
- **2026-10-22, 0.101.10** (`27b9705`, tag `aster-iroh-docs-v0.101.10`): `feat/writer-allowlist` (`d9c7a80`) cherry-picked `-x` as `416253e`, then the version bump to 0.101.10. Backlog O4 (handover-2s step 5): Aster restricts fleet policy and registry documents to enrolled writers. Validation: `cargo test --locked --all-features` all green (lib 94, client 5, sync 27 with 3 ignored, writer_allowlist 1 (10/10 repeated), the tie-break, wedge, gc and durable-set tests); clippy and fmt clean; Aster consumer trial (`fork_compat`) green apart from this tag's ledger entry.
- **2026-10-21, 0.101.9** (`be3b976`, tag `aster-iroh-docs-v0.101.9`): `feat/download-status` (`6d958e1`) cherry-picked `-x` as `6506761`, then the version bump to 0.101.9 (next patch above 0.101.8). Backlog P6: Aster's typed content-pending error reports this status. Validation: `cargo test --locked --all-features` all green (lib 89, client 5, sync 27 with 3 ignored, the tie-break, wedge and crash suites); `sync_redrives_known_missing_content_after_resync` 10/10; Aster's runbook §6.2 suite and preflight green on these pins.
- **2026-10-21, 0.101.8** (`18db38d`, tag `aster-iroh-docs-v0.101.8`): `fix/alreadysyncing-tiebreak-quiet` cherry-picked `-x` as `434f505` (test) and `9fae81c` (fix), then the version bump to 0.101.8 (next patch above 0.101.7, the highest Aster has published). Closes backlog T6. Validation: `cargo test --locked --all-features` all green (lib 88, client 5, sync 27 with 3 ignored, sync_alreadysyncing_tiebreak 1, sync_alreadysyncing_wedge 1, and the others); clippy `--all-features --all-targets -D warnings`, patch-file fmt and `--no-default-features` check clean. The whole `sync` suite ran 30 times: 29 passed; the one failure was `test_sync_via_relay` (a third successful `SyncFinished` against a matcher allowing two), not `sync_simple` and not an `AlreadySyncing` event; `sync_simple` passed 30 of 30. A comment-only follow-up (`18db38d`, from topic `edaa1ec`) updates the wedge test's note that the aborted round surfaces as a failed `SyncFinished`. Baseline for the one `test_sync_via_relay` failure: 0 of 30 whole-suite runs on `ebb13bc3` without row 39 (2 of 30 `sync_simple`), so 1 in 30 with it is not distinguishable from noise at this count; watch it. Consumer trial in Aster: the fork's suite through `fork_compat.sh`, `aster_transport_core` (432 passed, three clean runs; one earlier run had a single unidentified failure), `aster --all-features`, workspace clippy.
- **2026-10-21, 0.101.7-p1** (`ebb13bc3`, tag `aster-iroh-docs-v0.101.7-p1`): re-pin only (row 9). iroh, iroh-base and iroh-relay → `261ad623` (1.4.0); noq, noq-udp and noq-proto → `535bd884` (1.4.0); iroh-blobs `bcd00bb2` → `1ec44e44` (0.103.11); iroh-gossip `aed725d1` → `5fde770e` (0.101.1-p2); iroh-util `6c42d238` → `a90ea88d` (0.6.3-p2). The commit touches only Cargo.toml's `[patch.crates-io]` and Cargo.lock. No source change; the crate stays 0.101.7 and is not republished. Validation: `cargo test --locked --all-features` 117 passed, 4 ignored; clippy `--all-features --all-targets -D warnings` and fmt clean.
- **Flake to watch (root cause found 2026-10-21, fixed by row 39):** `sync_simple` failed 2 of 17 full `tests/sync.rs` runs on these pins ("Remote peer aborted sync: AlreadySyncing"), against 0 of 8 on the 1.3.2 pins. This was not an iroh 1.4.0 regression: row 22 (0.101.4) routed the tie-break loser's `AlreadySyncing` abort into `on_sync_finished`, so the loser's subscribers got a spurious `SyncFinished(Err)` that the test bails on. The 1.3.2 pins carried the same code; 0 of 8 there is chance at roughly 1 run in 20. Row 39 resets the connect without reporting it. Measure with the whole `sync` suite, as for row 20.

### 1.3.0 wave (2026-10-03 onward)

No upstream iroh-docs release forced a re-port; base stays `v0.101.0`. Releases in this wave, newest first:

| Version | Commit | Tag | Date | Change |
|---|---|---|---|---|
| 0.101.1014 | `1bb9637` | `aster-iroh-docs-v0.101.1014` | 2026-10-28 | Row 46 (pluggable `Clock`) on top of 0.101.1013-p1. |
| 0.101.1015 | `2bef072` | `aster-iroh-docs-v0.101.1015` | 2026-10-29 | Row 47 (sync inactivity timeout) on top of 0.101.1014. |
| 0.101.1013-p1 | `39164c2` | `aster-iroh-docs-v0.101.1013-p1` | 2026-10-28 | Re-pin only to iroh 1.4.2002, noq 1.4.1001 and the new iroh-blobs, iroh-gossip and iroh-util commits. |
| 0.101.1013 | `291471c` | `aster-iroh-docs-v0.101.1013` | 2026-10-27 | Row 45 (relayed entry fetches content announced before it) on top of 0.101.1012-p2. |
| 0.101.1012 | `f1228b4` | `aster-iroh-docs-v0.101.1012` | 2026-10-24 | Row 43 (gossip receive-loop spin on cancellation) on top of 0.101.1011. |
| 0.101.1011 | `caaa93b` | `aster-iroh-docs-v0.101.1011` | 2026-10-24 | Row 42 (completed sync reported after its slot was taken over) on top of 0.101.10-p2; first version under option E. |
| 0.101.10 | `27b9705` | `aster-iroh-docs-v0.101.10` | 2026-10-22 | Row 41 (per-document writer allowlist) on top of 0.101.9. |
| 0.101.9 | `be3b976` | `aster-iroh-docs-v0.101.9` | 2026-10-21 | Row 40 (per-hash download status) on top of 0.101.8. |
| 0.101.8 | `18db38d` | `aster-iroh-docs-v0.101.8` | 2026-10-21 | Row 39 (quiet tie-break loss) on top of 0.101.7-p1. |
| 0.101.7 | `df48e810` | `aster-iroh-docs-v0.101.7` | 2026-10-19 | Row 37 on top of 0.101.6. Pin until 0.101.7-p1 (2026-10-21). |
| 0.101.6 | `573efc68` | `aster-iroh-docs-v0.101.6` | 2026-10-16 | Row 36 on top of 0.101.5-p2. |
| 0.101.5-p2 | `85ec38b4` | `aster-iroh-docs-v0.101.5-p2` | 2026-10-16 | Re-pins the fork's own `[patch.crates-io]` to the stack Aster links it against: iroh `a4a9a76b` (1.3.2), noq `e75f3a55` (1.3.2), iroh-blobs `bcd00bb2` (0.103.10), and adds iroh-gossip `aed725d1` (0.101.1) and iroh-util `6c42d238` (0.6.3), which its lock had taken from crates.io as 0.101.0 and 0.6.0. The other forks had been re-pinned (rows 29–35) without an iroh-docs run on the new stack (review finding TM-7). No source change; the crate stays 0.101.5. Validation: lib 82, client 5, durable_set_crash 1 (1 ignored), gc 1, sync 27 (3 ignored) three times, sync_alreadysyncing_wedge 1, doc 1 (118 in all), all passing; clippy `--all-features --all-targets -D warnings` and `cargo fmt --check` clean. From then on the suite runs whenever any fork it depends on is re-pinned. |
| 0.101.5 | `0db8c5cc` | `aster-iroh-docs-v0.101.5` | | Row 25 (`set_bytes_durable`) plus rustfmt hygiene `00d1a3b`. |

- Same-day follow-up after noq 1.3.1: the fork's own patch block was re-pinned to iroh `1974e958` and noq `867a3a9a` (it still named iroh-blobs `b535aa30`; harmless, because the Aster repository's root patch overrides it and the registry dependency is `0.103`). Lock and pin changes only; the publisher skipped the unchanged version as identical. This re-pin exposed the noq 1.3.0 regression from upstream #794: `tests/sync.rs` (`sync_simple`, `test_sync_via_relay`, `sync_redrives_known_missing_content_after_resync`) failed every sync's accept-side close with `Read(ClosedStream)`, because iroh-docs' close sequence drains an already-finished stream with `read_to_end(0)`. Fixed in noq 1.3.1. Validation on the new pins: iroh-docs 118 (sync 27/27 twice), clippy clean.

### 1.0.1 wave (2026-07-02)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.4` | `f38c2a5cb140a83a1c97db4ace1063a7f67e4dfd` | `upgrade/iroh-docs-v0.101` |

- No upstream release; the wave's iroh/noq bump only. Releases during the wave:
- **0.101.1** (`6c011608`, tag `aster-iroh-docs-v0.101.1`): row 16. `fix/syncfinish` is the upstream-based source commit; `6d13844` is its provenance-preserving cherry-pick.
- **2026-08-13 sweep (`-p1` tags):** the fork's own `[patch.crates-io]`, which had named the GitHub mirror at the 1.0.0-wave iroh (`3c329f0c`) and noq (`ddb8829d`) and a pre-multifetch iroh-blobs, was moved to Forgejo at this wave's revisions, in dependency order noq → iroh → iroh-blobs → iroh-docs / iroh-gossip. Aster's product graph was never affected (its root patch overrides it), but this fork's own build and tests compiled a stack Aster does not ship, which is where fork patches get validated. No `src` change.
- **2026-08-14 addition:** passed its 98-test release suite (3 ignored), the native-stack source/package audit, Aster package checks and clippy, and a clean Aster `v0.3.20` candidate run of 612 workspace tests (8 ignored). One aggregate run hit the pre-existing timing assertion in `swarm_converges_with_sealed_grant_distribution`; that test then passed six consecutive all-feature runs and the final aggregate run passed.
- **0.101.2** (`c1987427`, tag `aster-iroh-docs-v0.101.2`): tagged and pushed to both remotes with a defective row 20. The tag is left in place rather than force-moved (a moved public tag is worse than a superseded one), so 0.101.2 exists as a real but superseded release. Never published to the registry.
- **0.101.3** (`d80d7a6c`, tag `aster-iroh-docs-v0.101.3`): four patches over 0.101.1: row 19 (write-authority retirement), row 18 (replica-event backpressure), row 20 (redrive-test correction) and row 21 (public API addition, the only public-surface change). **Consume 0.101.3, not 0.101.2.** Two of these correct defects that 0.101.1 introduced and shipped, both found by taking that release's one known "flaky test" seriously instead of quarantining it; each bisects to a specific Aster patch in this release line.
  - Row 18 closes what portal-sync tracked as OI-015, recorded as a release-gate flake; it was not one. `sync_large_read_import_after_peer_initiated_race` stalled at exactly 1027 of 2000 events on three independent runs and then sat until the 60 s timeout, while a passing run finished in 2.7 s. An identical stall count across runs is the `bounded(1024)` channel filling, not a race. With the channel unbounded the test passes 6/6 at ~2.7 s. The test had been failing since it was written and reproduces on 0.101.1.
  - Row 20: `sync_redrives_known_missing_content_after_resync` failed about one run in five. It was a stale test, not a defect: row 16 added a second `SyncFinished` and the test asserted an exact event set with an origin-blind matcher. Bisected to row 16: 20/20 pass at `6d13844^`, 9 failures in 40 after it.
  - **Row 20's first implementation was wrong, and 0.101.2 shipped it.** Admitting the resync as an optional matcher is not enough: `assert_next_unordered_with_optionals` tries required matchers before optional ones, so a required `match_sync_finished` broad enough to accept `Connect(Resync)` consumes it whenever it arrives first and orphans the real sync's event.
  - **A second attempt, partitioning completions by origin, was also wrong** and never shipped. Excluding `Connect(Resync)` from the required matcher makes it unsatisfiable in runs where only a resync completes, converting a 27.5% mismatch rate into a 2.2% timeout rate: a rarer failure, not a fixed one.
  - **No such partition exists.** Origin identifies why a synchronisation started; it cannot establish ownership by an artificial test phase, nor which completion caused the redrive, and either origin may legitimately satisfy phase two. Entry counts do not separate them either: a `DirectJoin` and a `Resync` that each reconciled nothing differ in origin while sharing an entry-count shape, and a queued reconciliation may itself carry entries an earlier snapshot missed. The shipped form asserts the shape of what must happen and inspects neither field.
  - **The measurement that cleared the first attempt was invalid.** It repeated the single test in isolation, the worst available control: with nothing else running, the real sync almost always finishes first, so the triggering ordering barely arises. An earlier revision of the ledger claimed "120 clean settled-binary runs" and called 0.101.2 reliably green; both claims were false and were retracted.
  - Evidence for 0.101.3: 11 unit tests covering DirectJoin-only, Resync-only, both orderings, a stale drain, a failed completion, an unrelated event, a completion from another peer, and repeated completions in phase 1; plus 110 consecutive full-suite runs under concurrency with zero failures, against 11 failures in 40 runs without row 20.
- **2026-08-24..26, 0.101.4 (row 22), remediated 2026-08-27:** during the portal-sync cutover campaign the AlreadySyncing wedge fix was committed directly on `upgrade/iroh-docs-v0.101`, with no topic branch and no `-x` trailers. `fix/alreadysyncing-wedge` (`dd71c384be`, stacked on `fix/syncfinish`) was reconstructed afterwards; it compiled and passed its regression tests before push. Its trailers point at the upgrade-branch release commits, the opposite of the normal flow, because the release existed first. The released tag and registry artifact were not touched. A stray `repro/alreadysyncing-wedge` branch (a duplicate pointer at the 0.101.4 tip, not a topic branch) was deleted locally and on origin. 0.101.4 skipped the fmt/clippy gates; `00d1a3b9` restored them.
- **Row 25** (`fix/durable-set-bytes` `77385ea71b`) followed the procedure: topic branch first, then `-x` onto the release branch as `a0192b7`. Released later as 0.101.5.
- Wave validation: per-fork fmt/clippy (`-D warnings`, `--all-features --tests`)/tests, then downstream `aster_transport_core` (242) and `aster --all-features` (94), PyO3 clippy clean, `maturin develop` and 1117 Python tests.
- Local checkout at the end of the cycle: `aster-iroh-docs-v0.101.4` (released code); the upgrade branch (past the tag, with the then-unreleased row 25 and fmt hygiene) for development.

### 1.0 wave (2026-06-21)

| Upstream base | Tag | Pinned commit | Branch |
|---|---|---|---|
| `v0.101.0` | `aster-iroh-docs-v0.101.0-p1` | `d9c091511de89a3e1310b23072804118822cebb6` | `upgrade/iroh-docs-v0.101` |

- Patch stack carried forward unchanged from rc.1; everything cherry-picked clean except a `Cargo.lock` regeneration. Tag == pinned commit == validated code.
- Validation: per-fork fmt/clippy/tests, then `aster_transport_core` (229) and `aster` (68) Rust tests and `maturin develop` + 1117 Python tests.

### rc.1 port (2026-06-07)

- Before the port Aster pinned `de983790c8` (`fix/batched-content-download-scheduling`), upstream base `v0.100.0` (`bbb1981`), target the same; stack range `v0.100.0..fix/batched-content-download-scheduling`. Earlier upgrade branch name: `upgrade/iroh-docs-v0.99`.
- Ported and published through `aster-iroh-docs-v0.100.0-p2`: fork `main` mirrored upstream `main` (`fc89461`); branch `upgrade/iroh-docs-v0.100` and tags `aster-iroh-docs-v0.100.0`, `-p1` and `-p2` pushed to `aster-rpc/iroh-docs`. Row 11 was also published on `fix/sync-redrive-missing-content-after-resync`, and the stacked topic branches (rows 12–15) were pushed so Cargo could resolve the pinned rev from GitHub.

| Commit | Purpose |
|---:|---|
| `7efdff0` | Cherry-pick of `81f3461`: Aster iroh/noq `[patch.crates-io]` entries, updated to explicit rc1 revs. |
| `87c1c00` | Ignore local `docs/aster/` internal notes. |
| `5acb0f3` | `Cargo.lock` resolves the Aster iroh/noq fork crates. |
| `4ae3eaf` | Row 10. |
| `2c8ab9b` | Row 11. |
| `e1f9340` | Row 12. |
| `1410768` | Row 13. |
| `027467d` | Row 14. |
| `de98379` | Row 15. |

- Validation: `cargo fmt --check`; `cargo test sync_emits_content_ready_for_already_local_content -- --nocapture`; `cargo test --test sync sync_redrives_known_missing_content_after_resync -- --nocapture`; `N_ENTRIES=2000 cargo test -p iroh-docs sync_large_read_import_after_peer_initiated_race -- --nocapture`; `N_ENTRIES=2000 RUST_LOG=iroh_docs=info cargo test --test sync sync_gossip_bulk -- --nocapture`; `cargo test --all-features`; `cargo clippy --all-features --tests -- -D warnings`; `cargo test missing_hashes_are_tracked_per_namespace`; `cargo test sync_redrives_known_missing_content_after_resync`; `cargo test --test sync test_download_policies -- --nocapture`.
- Portal H2 local-path validation: `RUSTC_WRAPPER= BASE=500 HIGH=1 PORTAL_SYNC_BLOB_FETCH_TIMEOUT_MS=5000 RUST_LOG=info,portal_sync_session=debug,portal_syncd::sync_supervisor=debug,iroh_docs=info scripts/phase5/sync/h-content/many-small.sh` passed: 500 files converged on B after ~22 s, sampled content intact, and the 501-file probe converged. This validated correctness with the batching patches but did not materially improve H2 wall clock versus the prior ~22 s baseline; the remaining time is likely outside this scheduling round-trip path.
- The rc.1 command sequence was `git cherry-pick -x 81f3461` then `git cherry-pick -x 4ae3eaf` onto `upgrade/iroh-docs-v0.100` from `v0.100.0` (after reviewing `v0.99.0..v0.100.0`), then tag `aster-iroh-docs-v0.100.0-p1` ("content-ready patch"). The Aster root patch block then pointed at `https://github.com/aster-rpc/iroh-docs`; it now points at the Forgejo repository.
- Until replacement tags were cut, path-override consumers kept the local checkout on the `fix/batched-content-download-scheduling` tip; the end-of-cycle checkout tag was `aster-iroh-docs-v0.100.0-p1`.
