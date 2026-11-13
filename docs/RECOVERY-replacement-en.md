# Replacing a damaged raftkv instance

> Синхронизация статусов 2026-11-17: senior-architect объявил **APPROVED**
> для точной редакции `manifest-TASK-1025-round8-final.json` (раунд8,2026-11-16).
> SA-1213/1215 CLOSED; SA-1216/1217/1218 LOW OPEN. TASK-1025-1 разрешена;
> остальные задачи — по DAG, TASK-1024 — после -3 и независимого review.
> Перед данными: corpus.csv/hash и независимое ревью CSV/методики; пилот
> стоимости всех строк/STOP; уведомления>1h. SA-1218: источник bytes и тип
> sink Persist фиксируются в CSV до данных и совпадают в -1/-3.
> Исполнение NOT RUN, исходы UNKNOWN,409.60h ASSUMPTION/cap410h.
> SA-1183 ACCEPTED_WITH_CONDITION; M36/M37 и ревью обязательны.
> Это документальная дельта статусов после APPROVED, не повторное одобрение
> новых hashes. Ниже упоминания ожидания ревью прежних раундов исторические;
> текущий допуск определяется вердиктом раунда8 и этим блоком.

This procedure handles a complete corrupt v4 packet by preserving the damaged
instance and replacing it under a never previously used server ID. It requires
a healthy quorum of the current configuration and a trusted, sufficient stopped
source. It does not recover a lost quorum from an old backup.

The implemented tools are `-maintenance-stdin`, `-prepare-replacement`, and
`-replacement-manifest`. The operator controls processes, paths and isolation.
There is no automatic recovery or network administration API. Tests use temporary
files and real TCP; they do not qualify physical power loss or a particular disk.


## Proposed TASK-1025 compatibility (not implemented)

The operating procedure below currently handles v4 and legacy nested gob data.
The [transition proposal](TASK-1025-codec-contract.md) adds independently
selected W/T/C/M/K/S codecs. W selects a single R reader/writer within final v4. C/M/K convert only
incoming v3 data during direct import, retaining the originals; the final
profile reads only its selected representation. A running node never rewrites
the active snapshot or committed entries. GSI1 retains
scalar bytes. A proposed version-2 recovery manifest records the codec vector, which must match the running build at activation;
version-1 evidence remains read-only provenance. Conversion, if required, must
precede source sealing, not edit a set after its hashes have been published.
All participants must use the same verified build before protocol work starts.
No separate codec converter is planned. New-ID,
Nonvoter, quorum and C/C2 requirements below remain mandatory; this proposal does
not close SA-1183 or qualify physical power loss.

## Independent inventory

`-replacement-inventory` names a separate JSON file delivered through a channel
controlled by the operator. Both inventory and manifest must be outside the
source and destination. Obtain `ManifestSHA256` from the trusted `seal-source`
response and verify it independently. Hashing an unknown manifest and placing
that hash in an inventory does not establish provenance.

Example: source 0, damaged voter 2, replacement 3:

```json
{
  "ManifestSHA256": "<SHA-256 from the trusted seal-source response>",
  "Provenance": "<deployment inventory, configuration history and operation record>",
  "UsedIDs": [0, 1, 2],
  "RetiredID": 2,
  "SourceStopped": true,
  "QuorumVerified": true,
  "ExclusivePaths": true,
  "Members": [
    {"ID":0,"ConfigAddress":"0","RPCAddress":"127.0.0.1:9991","Host":"host-a","Directory":"/srv/raft/node-0"},
    {"ID":1,"ConfigAddress":"1","RPCAddress":"127.0.0.1:9992","Host":"host-b","Directory":"/srv/raft/node-1"},
    {"ID":2,"ConfigAddress":"2","RPCAddress":"127.0.0.1:9993","Host":"host-c","Directory":"/srv/raft/node-2"},
    {"ID":3,"ConfigAddress":"127.0.0.1:9994","RPCAddress":"127.0.0.1:9994","Host":"host-d","Directory":"/srv/raft/node-3"}
  ]
}
```

`UsedIDs` covers the full known ID history, including removed nodes. `Members`
matches the checkpoint configuration, including the newly committed Nonvoter.
`ConfigAddress` comes from that configuration; bootstrap entries may use numeric
ID strings rather than their actual `RPCAddress`. For the new member those two
addresses must match. Directory paths are absolute.

The three booleans are operator attestations: the source is stopped during the
copy, a quorum was verified when obtaining the checkpoint, and other writers
are excluded. The tool validates structure, configuration, IDs, files and hashes.
It cannot independently establish deployment history, remote host identity or
absence of hidden writers. Unknown provenance means refusal. There is no cluster
UUID or protection against a malicious local operator.

## Procedure

1. Stop and isolate the damaged node; disable automatic restart and RPC access.
   Preserve an independent full copy, original error, ID, program revision and
   hashes of every file. Keep the original directory isolated. Do not truncate
   the journal, start the node to copy it, or create an empty database under its ID.
2. Pause client writes and other membership changes. Reserve the new ID/address
   and add its address to `-peers` on **every** healthy process. Restart healthy
   nodes with their existing IDs/directories in maintenance mode:

   ```sh
   raftkv -maintenance-stdin -number=0 -data-dir=/srv/raft/node-0 \
     -rpc-addr=127.0.0.1:9991 \
     -peers=1=127.0.0.1:9992,2=127.0.0.1:9993,3=127.0.0.1:9994
   ```

   Keep stdin open. EOF or SIGTERM stops the process normally. HTTP/pprof stay
   disabled; stdin/stdout carry JSON Lines and logs go to stderr. On the current
   leader obtain status and a successful verification:

   ```json
   {"operation":"status","requestID":"status-1","timeout":5000}
   {"operation":"verify","requestID":"verify-1","timeout":5000}
   ```

3. Commit the new Nonvoter. The numbers below are examples: use the **actual**
   current term and equal committed/latest configuration indices:

   ```json
   {"operation":"add-nonvoter","requestID":"add-3","expectedTerm":7,"expectedConfigIndex":42,"serverID":3,"address":"127.0.0.1:9994","timeout":30000}
   ```

   Require success, the configuration record index, and a stable committed
   configuration containing the new Nonvoter. Keep the old voter for now.
4. With refreshed expected term/index, request a seal:

   ```json
   {"operation":"seal-source","requestID":"seal-3","expectedTerm":7,"expectedConfigIndex":43,"serverID":3,"timeout":30000}
   ```

   Seal performs VerifyLeader, captures C and waits for applied≥C.
5. Successful seal means the source has fully stopped, the sufficient S/R/L set
   has been inspected and the manifest made durable. Preserve `manifestPath`,
   `manifestHash`, checkpoint, revision and inventory separately. The set uses
   the exact snapshot selected by the WAL, not simply the newest snapshot.
6. Prepare a copy. The destination parent must exist and the destination itself
   must not. Source and destination must be distinct and not nested. Exclude
   other writers:

   ```sh
   raftkv -prepare-replacement=/srv/raft/seal-3.json \
     -replacement-source=/srv/raft/node-0 \
     -replacement-destination=/srv/raft/node-3 -replacement-id=3 \
     -replacement-inventory=/srv/raft/inventory-3.json
   ```

   This offline process creates no Transport/FSM/CM/HTTP. Exit code 0 follows
   validation, file/directory Sync, rename and parent Sync. Files have independent
   inodes; term/vote/S/R/L are not edited. PID files, process configuration and
   the old identity are not copied. Existing destinations are never overwritten.
7. Restart the source under its **original ID and directory**, still using
   `-maintenance-stdin`. Wait for a healthy quorum and successful VerifyLeader.
   With three voters and one damaged node, stopping the source leaves 1/3:
   this is an intentional outage without new confirmations or membership changes.
8. Start the new identity with its manifest and inventory, in maintenance mode:

   ```sh
   raftkv -maintenance-stdin -number=3 -data-dir=/srv/raft/node-3 \
     -rpc-addr=127.0.0.1:9994 \
     -peers=0=127.0.0.1:9991,1=127.0.0.1:9992,2=127.0.0.1:9993 \
     -replacement-id=3 -replacement-manifest=/srv/raft/seal-3.json \
     -replacement-inventory=/srv/raft/inventory-3.json
   ```

   Before transport starts, validation checks identity, address, Nonvoter,
   complete set and manifest, then persists the `activated` replacement.json marker.
9. Verify the leader again and capture C2≥C from status. Require leader
   `matchIndex[3]≥C2`, replacement `appliedIndex≥C2` and configuration consistency.
   Repeat in the new term after a leader change.
   Stop/restart the replacement with the same files/ID, in maintenance mode,
   **without** replacement-manifest, replacement-id or replacement-inventory.
   Recheck catch-up. C/C2 are never installed as a durable commitIndex: the
   protocol re-establishes that index.
10. On the current leader remove the old ID, wait for success and a stable
    committed configuration, then promote the new ID. Refresh expected values
    for each operation; the following indices are illustrative:

    ```json
    {"operation":"remove","requestID":"remove-2","expectedTerm":8,"expectedConfigIndex":43,"serverID":2,"timeout":30000}
    {"operation":"promote","requestID":"promote-3","expectedTerm":8,"expectedConfigIndex":50,"serverID":3,"address":"127.0.0.1:9994","timeout":30000}
    ```

    Check receipt/application of the promotion index on the replacement. A
    follower's committed/latest fields may differ: use the successful leader
    future and committed configuration together with the replacement's indices.
11. After configuration, catch-up/application and restart checks, allow HTTP by normally
    restarting verified nodes without maintenance, retaining their IDs, directories
    and current addresses. Use strong `/get/` reads on the verified leader to
    check the entire known control data set, then resume writes and check the next write/read.
    Preserve the operation record, manifests and damaged original; cleanup is
    outside this procedure.

## Failure and restart

| Failure point | Safe action |
| --- | --- |
| No quorum, unknown source or incomplete inventory | BLOCKED; preserve data; do not manufacture a manifest |
| Changed/invalid manifest, file or snapshot; insufficient suffix | Refuse; investigate and obtain a sufficient trusted source |
| Before destination publication | Never start `.preparing-*`; after fixing the cause, prepare again into an absent destination |
| Destination renamed but parent Sync failed | No success was returned; do not overwrite the existing destination. Only full first-start validation can admit this complete copy |
| Before activated publication | Repeat the authorized first-start validation with the same manifest/inventory |
| Activated visible, including a final Sync error | Ordinary strict startup of the same ID, without manifest flags; re-pin the marker and its name before the protocol starts |
| Corrupt marker/set or different ID | Refuse; never fall back to an empty node |
| Membership error/unknown/timeout | Reconcile fresh status and VerifyLeader; do not blindly retry or manually roll back files/configuration |

After activation the original WAL hashes no longer apply because replication
changes the data. Identity remains pinned and the current set undergoes normal
strict v4 startup, including recovery of an allowed short tail. Abandoned staging
and activation directories are not automatically removed.

TASK-1025 proposal (PROPOSED): WAL v4, one direct v3→final-v4 import. W=GO selects only CFC1-R reader/writer; W=NO_GO selects only gob-R; UNKNOWN blocks release. Empty R does not identify a profile: stopped-cluster build inventory is mandatory. The owner accepted a1.05 time bound, reports of every degradation and a total410h cap with notifications before work exceeding1h. This does not prove zero regression. The128/256-pair methodology requires independent review. Outcomes remain UNKNOWN. See the [public contract](TASK-1025-codec-contract.md).
