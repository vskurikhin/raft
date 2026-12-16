# Release Notes — 1.4.0 release candidate

## Status and range

**Unpublished release candidate.** These notes compare `v1.3.0` with commit
`f0882a6877c92f2b2232ce5ded8da490c0acd8f9` plus the pending working-tree
changes. Qualification is pending.

**Before upgrading an existing cluster**, plan a full outage and an independent
backup. The standard `raftkv` executable now requires atomic storage. Normal
startup refuses legacy v3 data. See [Compatibility and upgrade](#compatibility-and-upgrade).

## Atomic persistence

WAL v4 records Raft metadata, the reference to the selected snapshot and log
changes together. Snapshot contents remain in separate files. Recovery opens
the exact snapshot identified by the WAL and checks it against the recorded
state. It cannot substitute a newer snapshot just because one exists.

After a complete base record, a short final header or an incomplete packet
with a valid header can leave a usable prefix. Loading rewrites that prefix
as a consistent base. A missing complete base, an invalid complete header
or a complete corrupt packet stops recovery. The reader never skips past
corruption to find a later record.

See the [on-disk format](API-Data-v3-en.md#durability) and
[Raft durability guarantees](API-ConsensusModule-en.md#durability).

## Snapshot and recovery changes

Version 1.3.0 already supported snapshots and `InstallSnapshot`. This candidate
changes how the node publishes, transfers and restores snapshots.

- File storage synchronizes snapshot files and directory entries during
  publication. Managed retention keeps prior snapshots until explicit cleanup.
- During operation, the state machine runs `Restore` in sequence with application
  and snapshot callbacks. A callback may close its reader but must finish reading
  before returning. Raft checks the close result and closes the reader if needed.
- The TCP receiver limits the snapshot body to its declared length. One
  size-dependent deadline covers queueing, transfer, processing and the reply.

## Maintenance and trusted replacement

The [flag reference](Flags-en.md#maintenance-storage-conversion-and-node-replacement)
covers eight new options and the combinations that startup accepts.

| Operation | Flags |
|---|---|
| Run local JSON Lines commands on standard input with HTTP disabled | `-maintenance-stdin` |
| Convert offline storage and exit | `-upgrade-storage` |
| Prepare a replacement from a sealed manifest | `-prepare-replacement`, `-replacement-source`, `-replacement-destination` |
| Authorize the prepared node's first maintenance start | `-replacement-manifest` |
| Supply the trusted inventory and new node ID for both stages | `-replacement-inventory`, `-replacement-id` |

[Replacing a damaged instance](RECOVERY-replacement-en.md) requires a healthy
quorum, a new ID committed as a nonvoter, a trusted source stopped for copying
and an independent inventory. Verify the manifest hash through a trusted
channel. An arbitrary backup cannot reconstitute a lost quorum.

## Compatibility and upgrade

The library retains its legacy storage profile. Atomic mode introduces
`AtomicStorage` for joint persistence and requires `ManagedSnapshotStore`
when snapshots are configured. Existing atomic state selects atomic mode
even if the caller does not explicitly request it.

For the [offline v3 → v4 conversion](API-Data-v3-en.md#explicit-v3--v4-conversion):

1. Stop client writes and every node. Make an independent full copy of all
   node directories, including snapshots. Keep the matching old executable.
2. With writers stopped, run `raftkv -upgrade-storage -data-dir=<directory>`
   separately for each node. The built-in `d3-v3-backup/` omits snapshot files
   and cannot replace the full copy. If conversion fails, keep the cluster
   stopped and preserve the source for diagnosis.
3. Use one verified build throughout the cluster. Mixed builds and rolling
   upgrades are unqualified. There is no reverse converter. Restore the old
   full copy only before any upgraded node starts protocol work. Even a new
   term or vote can make rollback unsafe.

## Unchanged representations and test organization

WAL v4 changes the outer disk format. The KVC1 command encoding, Data1
representation and AppendEntriesBytesV1 wire format remain in use. The
[existing gob encodings](API-Data-v3-en.md#7-what-remains-in-gob) include
cluster configurations, snapshot metadata and KV snapshot contents.
The [HTTP contract](API-HTTP-en.md) and existing flag defaults are unchanged.

The project archived 32 prototype test files. Seven existing scenarios moved
to topic-specific files. New regression checks cover how production readers
handle stored configurations, scalars, snapshot metadata and invalid recovery
or upgrade inputs.

## Validation

Only results for the final candidate belong here. Earlier runs do not qualify
this tree. The candidate fingerprint, actual Go version and observed platform
will be recorded during qualification. The target platform is `darwin/arm64`.

| Check | Candidate result | Scope or condition |
|---|---|---|
| Focused scenarios | NOT RUN | Storage, snapshots, recovery and upgrade |
| Full suite | NOT RUN | Production packages |
| Race detector | NOT RUN | Production packages |
| Go vet | NOT RUN | Production packages |
| Linter | NOT RUN | Production packages |
| HTTP parity | NOT RUN | Conditional SKIP if the baseline executable or manifest is unavailable. A skip provides no parity evidence. |
| Stress | NOT RUN | Authorization deferred until qualification succeeds, by decision of 16 December 2026. |

## Remaining uncertainty

The failure model assumes storage honors completed file and directory
synchronizations and preserves durable data. Killing a process with `SIGKILL`
cannot simulate physical power loss. End-to-end zero data loss (RPO=0) for
acknowledged HTTP writes remains unproven. Hashes can check consistency with
a supplied inventory, but cannot establish its origin. Historical results
apply only to the builds and inputs for which evidence exists.

Results on other platforms are UNKNOWN. Performance, latency, requests per
second, CPU use and peak memory for the final build are UNKNOWN. This release
cycle has no numerical performance acceptance threshold.

## Licensing

Licensing is unchanged. See the [Apache-2.0 license](../LICENSE) and
[NOTICE](../NOTICE) for attribution.
