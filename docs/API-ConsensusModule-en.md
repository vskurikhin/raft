# Consensus Module API Reference (package `raft`)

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

## Purpose

The root package `raft` implements the Raft consensus protocol (version 3):
leader election with pre-vote, log replication, entry commitment, cluster
membership changes, state machine snapshots, and leader verification without
writing to the log. The package is used by the KV service
(`pkg/kvservice`) and the executables under `cmd/...`.

## 1. Constants

| Name                        | Value  | Purpose                                                                                                                                                                                        |
|-----------------------------|--------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `ProtocolVersion`           | 3      | Raft protocol version. Compatibility with versions 0–2 is not supported.                                                                                                                       |
| `TCPRPCTimeout`             | 200 ms | TCP RPC timeout in the production transport: the window of one request/reply RPC exchange; derivatives — the quorum check window = 2 × 200 = 400 ms, the heartbeat ceiling = ⌊400/4⌋ = 100 ms. |
| `ConnectionTCPRPCTimeout`   | 165 ms | Deadline for establishing a TCP connection (net.DialTimeout); the historical RPC timeout value.                                                                                                |
| `InstallSnapshotTimeout`    | 310 ms | Base of the snapshot transfer deadline: the final deadline scales with the data volume (base × ⌊DataSize/256KiB⌋) on the sender.                                                               |
| `DefaultApplyBatchInterval` | 50 ms  | Interval at which the leader loop checks whether entries must be applied to the state machine; accumulated commits are merged into a single batch.                                             |
| `DefaultHeartbeatTimeout`   | 33 ms  | Default leader heartbeat period.                                                                                                                                                               |
| `DefaultReelectionTimeout`  | 430 ms | Default election timeout base: the actual timeout is derived from it by a random value; the election window is [430; 860).                                                                     |
| `DefaultTickerTimeout`      | 20 ms  | Default election ticker tick.                                                                                                                                                                  |
| `LeaktestBudget`            | 600 ms | Unified goroutine leak-check budget: max(in-memory RPC timeout, TCPRPCTimeout) + 100 ms.                                                                                                       |
| `DefaultSnapshotInterval`   | 3 s    | Interval of snapshot necessity checks.                                                                                                                                                         |
| `DefaultSnapshotThreshold`  | 1024   | Minimum number of entries after the last snapshot that triggers a new one; a compromise between FSM load and recovery time.                                                                    |

Admissible timer bounds (`Min*`/`Max*`) — see section 2.

Log entry types — values of `LogType`: `LogCommand` (client command),
`LogNoop` (leader's no-op entry), `LogConfiguration` (cluster membership
change).

The `ProtocolVersion` number did not change with the move to byte `Data`,
but the AppendEntries network representation and the log format did:
nodes of the previous and the new build are incompatible, a cluster runs a
single build ([API-Data-v3-en.md](API-Data-v3-en.md),
[Data-v3-migration-en.md](Data-v3-migration-en.md)).

Suffrage — values of `ServerSuffrage`: `Voter` (voting server), `Nonvoter`
(non-voting; cannot be elected leader).

## 2. Timer bounds and invariants

```go
func ValidateTiming(tc TimerConfig) error
```

`ValidateTiming` validates the node's timing parameters: individual bounds
of every parameter (range and a whole number of milliseconds). The function
is pure, without side effects; all violations are collected into a single
error (`errors.Join`).

Cross-parameter invariants:

- `Reelection >= 10 * Heartbeat` — a follower does not start elections
  between heartbeats of a live leader;
- `Ticker <= Reelection / 10` — the tick defines the quantization error of
  the election timeout;
- `ApplyBatch <= Reelection`.

Every value must be a whole number of milliseconds; a zero or negative
`TimerConfig` field means the default of the corresponding `Default*`
constant.

## 3. Errors of the raft package

| Name                              | Message                                    | When returned                                                                                                                                                             |
|-----------------------------------|--------------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `ErrNotLeader`                    | `raft: not leader`                         | A leader operation (`Apply`, `VerifyLeader`, `LeadershipTransfer`, a membership change) is invoked on a node that is not the leader.                                      |
| `ErrLeadershipLost`               | `raft: leadership lost while committing`   | Leadership was lost before commitment: pending futures are resolved with this error when the leader steps down to a follower.                                             |
| `ErrUnsupportedProtocol`          | `raft: unsupported protocol version`       | An incoming RPC uses a protocol version other than 3 (`checkRPCHeader`).                                                                                                  |
| `ErrLeadershipTransferInProgress` | `raft: leadership transfer in progress`    | `Apply` during a leadership transfer; a repeated `LeadershipTransfer` while one is already in progress.                                                                   |
| `ErrTooManyUncommittedEntries`    | `raft: too many uncommitted log entries`   | The leader's uncommitted log tail reached the limit (4096): the quorum is unavailable or peers cannot keep up with the load.                                              |
| `ErrNothingNewToSnapshot`         | `raft: nothing new to snapshot`            | There are no new committed entries to create a snapshot from.                                                                                                             |
| `ErrBatchFSMResponseMismatch`     | `raft: ApplyBatch response count mismatch` | `BatchingFSM.ApplyBatch` returned a number of responses not equal to the number of entries; the error is delivered to all futures of the batch via `ApplyFuture.Error()`. |

## 4. Marker errors contract.Err*

Protocol marker errors are declared in `pkg/raft/contract` and used by
consumers directly with the package qualifier. They are NOT re-exported into
the root package: a `var` re-export would create a second instance of the
error, breaking `err == ErrX` and `errors.Is` comparisons between the root
and leaf packages.

Complete inventory (taken from `go doc -all ./pkg/raft/contract`,
VARIABLES section; the package has no other marker errors):

| Name                         | Message                             | When returned                                                                                                |
|------------------------------|-------------------------------------|--------------------------------------------------------------------------------------------------------------|
| `contract.ErrEnqueueTimeout` | `raft: timeout enqueuing operation` | Timed-out enqueueing of an operation (e.g., `Apply` with a full `applyCh`).                                  |
| `contract.ErrNotImplemented` | `raft: not implemented`             | RPC methods not implemented yet (`TimeoutNow`, `InstallSnapshot`, `AppendEntriesPipeline` in the transport). |
| `contract.ErrNotReachable`   | `raft: peer not reachable`          | An RPC send attempt to a peer that is not connected to or disconnected from this transport.                  |
| `contract.ErrRaftShutdown`   | `raft: raft is shutdown`            | Operations of a stopped Raft node (after `Stop`/`Shutdown`), including RPC sends over a closed transport.    |

## 5. Constructor and lifecycle

```go
func NewConsensusModule(
	id int,
	peerIds []int,
	transport Transport,
	storage Storage,
	fsm FSM,
	ready <-chan any,
	snapshots ...SnapshotStore,
) *ConsensusModule
```

`NewConsensusModule` creates a new consensus module instance.
Precondition: `transport != nil` — on violation the function terminates
immediately under the fail-fast strategy (panic); the check also catches a
typed nil pointer in the interface. This is the only validation performed
before goroutines start: restoration from storage and snapshots happens in
the constructor before goroutines are launched, and elections begin only
after the `ready` channel is closed.

```go
func (cm *ConsensusModule) Report() (id, term int, isLeader bool)
```

`Report` returns a report of the node's state: identifier, current term,
and the leader flag; an observation point without side effects.

```go
func (cm *ConsensusModule) Stop()
```

`Stop` stops the module: sets the `Dead` state, closes the shutdown
channel, and waits for all goroutines (`wg.Wait()`). The method is
idempotent: repeated and concurrent calls are safe; there is no early
return without waiting for the goroutines.

## 6. Roles and transitions

The state machine `CMState` — `Follower`, `PreCandidate`, `Candidate`,
`Leader`, `Dead` (terminal; set by `Stop`). The `String()` method returns
the state name.

```
Follower ──election timeout──▶ PreCandidate ──PreVote quorum──▶ Candidate ──RequestVote quorum──▶ Leader
   ▲                              │ quorum lost/higher term       │ higher term                    │
   └──────────────────────────────┴───────────────────────────────┴────────────────────────────────┘
                                     any state ── Stop() ──▶ Dead
```

Elections are implemented in `raft_cm_election.go`:

- **Follower → pre-candidate.** When the election timeout expires without
  messages from a leader, the timer `runElectionTimer` starts
  `runPreCandidate`. The node enters `PreCandidate` WITHOUT incrementing
  its own term and WITHOUT persisting state: the pre-vote does not increase
  the node's term and does not reset the peers' timers, so a partitioned
  node cannot disrupt the cluster.
- **Collecting replies.** `collectPreVoteReplies` gathers RequestPreVote
  replies; a quorum of granted replies leads to
  `startElectionAfterPreVote` — the node waits a random pause (up to 50 ms,
  so that several nodes do not start elections simultaneously) and starts
  the real election. Losing the quorum or a higher term returns the node to
  `Follower` via `becomeFollowerLocked`.
- **Candidate.** `startElectionLocked` increments the term, votes for
  itself, and sends `RequestVote` to every voter. A quorum of votes
  transitions the node to `Leader`; a single-node cluster wins immediately.
- **Stepping down.** On a higher term from another node (in RequestVote and
  RequestPreVote replies — `becomeFollowerLocked`) the node becomes a
  follower; on pre-vote timeout without a quorum it also returns to a
  follower.
- **Relation to timer bounds.** The invariant
  `Reelection >= 10 * Heartbeat` guarantees that a follower does not start
  elections between heartbeats of a live leader; the random election
  timeout `electionTimeoutLocked` returns a duration from the range
  [base; 2·base) — the built-in protection against simultaneous no-quorum
  elections (split vote).
- **Observation.** `Report()` returns `(id, term, isLeader)` — an external
  observation point of the state machine.

## 7. Client path

```go
func (cm *ConsensusModule) Apply(command []byte, timeout time.Duration) ApplyFuture
func (s *Server) Apply(cmd []byte, timeout time.Duration) ApplyFuture
```

`Apply` submits a command to Raft and returns an `ApplyFuture`; the command
is applied to the state machine after commitment. The `timeout` argument
bounds only the enqueueing into the `applyCh` channel: on expiry a future
with the `contract.ErrEnqueueTimeout` error is returned. On a non-leader —
`ErrNotLeader`; during a leadership transfer —
`ErrLeadershipTransferInProgress`; after the node is stopped —
`contract.ErrRaftShutdown`.

The command is the ready-made bytes of the application representation:
Raft neither parses nor re-encodes them. Before publishing the entry to
the log, `Apply` makes its own copy of the bytes (`cloneLogData`,
`raft_cm_leader.go`), preserving the distinction between `nil` and a
non-nil empty slice. Until `Apply` returns, the caller does not modify the
buffer; after it returns, the buffer may be modified and reused even if
the future has not completed yet. An empty slice and `nil` are valid and
distinct `LogCommand` data; their meaning is defined by the state machine.
For example, the KV service encodes a command once and passes the bytes:

```go
data, err := kvservice.EncodeCommand(cmd) // KVC1 format, pkg/raft/codec
if err != nil {
	return err
}
future := server.Apply(data, timeout)
```

The byte format of KV service commands and the representation of `Data`
in the log and on the network — [API-Data-v3-en.md](API-Data-v3-en.md).

Acceptance, persistence, commitment and result boundaries are described in
the [Durability section](#durability).

```go
func (cm *ConsensusModule) VerifyLeader() Future
func (s *Server) VerifyLeader() Future
```

`VerifyLeader` verifies that the node is still the leader using the
ReadIndex mechanism (Raft, §8): quorum confirmation without writing to the
log. On a non-leader a future with `ErrNotLeader` is returned immediately;
the quorum threshold is taken from the voter set of the current
configuration.

```go
func (cm *ConsensusModule) LeadershipTransfer(targetID ServerID) LeadershipTransferFuture
```

`LeadershipTransfer` initiates a graceful leadership transfer to the given
node: checks (the target is not the node itself; the target is a voter; no
transfer is in progress) and enqueueing of the future into the transfer
channel. Returns a future with `ErrNotLeader` on a non-leader and with
`ErrLeadershipTransferInProgress` if a transfer is already in progress; the
result is awaited via `LeadershipTransferFuture`.

## 8. RPC handlers

Handlers of incoming consensus-module RPCs (the signatures are part of the
exported API, aligned with the transport contract):

```go
func (cm *ConsensusModule) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) error
func (cm *ConsensusModule) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) error
func (cm *ConsensusModule) RequestPreVote(args RequestPreVoteArgs, reply *RequestPreVoteReply) error
```

- `AppendEntries` — the leader's request to append log entries (§5.3).
  Durability boundary: the `Success: true` reply is sent only after the
  accepted entries have become durable on the follower — the leader is
  entitled to commit an entry based on such a reply.
- `RequestVote` — vote request (§5.4.1). Candidates that are not voters in
  the current configuration are rejected.
- `RequestPreVote` — pre-vote (§4 Pre-Vote): does not change `votedFor` and
  `currentTerm`, does not persist state, does not convert the node to a
  follower on a higher term; additionally checks whether the recipient
  knows a live leader.

RPC sending is performed by the `Transport` interface (section 13):
transport errors (`contract.ErrNotReachable`, `contract.ErrRaftShutdown`,
`contract.ErrEnqueueTimeout`) are returned in `err`; logical Raft errors
(higher term, log conflict) — in `reply` with `err == nil`.

<a id="durability"></a>

### 8.1. Durability: boundaries and recovery

This section is the primary location for the existing durability promises.
Application statuses and retries are described in the [HTTP API](API-HTTP-en.md#durability),
and the data representation in [API-Data-v3](API-Data-v3-en.md#durability).
This describes `Apply([]byte)` and KVC1, legacy v3 storage and the integrated
atomic v4 profile with managed snapshots. It is not a finished
D-ACID-3 release or final qualification of its guarantees.

The following events are distinct:

1. **Acceptance** — the command enters `applyCh`. This alone is neither
   persistence nor commitment; Apply's `timeout` bounds only this step.
2. **Durable local persistence** — a FileStorage operation that changes the
   medium successfully completes the required synchronization. The leader
   persists its entries before replication and counting its own replica.
3. **Commitment** — Raft's quorum and current-term rules have been satisfied.
   One follower reply or a local Sync does not replace these rules.
4. **Application** — the committed command is passed to the FSM. A persisted
   log does not imply that the state machine has already applied it.
5. **Library result** — for LogCommand, ApplyFuture completes after the FSM
   call. Check both Error() and Response(): a command error may be in Response()
   while Error()==nil.
6. **HTTP result** — the client receives and parses the application response.
   HTTP 200 alone does not imply StatusOK; a lost reply makes the outcome
   unknown rather than cancelling the entry.

| Path | What precedes the dependent reply or action |
| --- | --- |
| AppendEntries accepting entries | log persistence before Success=true |
| RequestVote granting a vote | currentTerm/votedFor persistence before returning a positive reply |
| Adoption of a higher term | persistence of the new term and cleared vote before actions relying on this transition, including reporting the adopted term |
| Starting elections, including TimeoutNow | new term and self-vote persisted before RequestVote; TimeoutNow Success follows election startup |
| InstallSnapshot | snapshot publication and changed state/log persistence before Success; an already covered snapshot may be a successful no-op |
| PreVote | does not change currentTerm/votedFor and performs no persistence |

A delay in synchronous persistence delays the dependent reply. FileStorage
write errors terminate the process immediately; they never return success.
Snapshot reception/publication errors are returned through InstallSnapshot
without success. Assigning a reply field inside a handler is not yet sending
the response through the transport.

In legacy mode the four scalars reside in separate files, persisted in this
order: currentTerm, votedFor, lastSnapshotIndex, lastSnapshotTerm, then the
v3 log. These operations do not provide joint atomicity.

Atomic mode uses `AtomicStorage.StoreState(StateWrite)` under `cm.mu`: one
synchronous operation carries complete metadata S, reference R and the change
to log L. The first write uses `ReplaceLog` (Base); a suffix change uses
`ReplaceSuffix` (Append, or Base for conflicts); metadata alone uses `KeepLog`
(State). Term/vote changes create no Raft entry or index. An unchanged durable
X performs no write; dirty marks are cleared after successful return. Atomic
mode has no second Set path. `LoadState` returns independent S/R/L values and
stabilizes the accepted file before startup.

`Config.RequireAtomicStorage` passes through `kvservice.New`, `raft.New` and
`Server.Serve` to the CM constructor. True selects atomic for empty storage
and rejects legacy data or a provider without AtomicStorage. False retains
legacy for empty/legacy storage; existing v4 always selects atomic. A load
error never means empty storage and never enables fallback.
`NewConsensusModule` and the `NewKVService` helper retain false by default.

**Atomic snapshots:** CM requires `ManagedSnapshotStore` and enables managed
retention before goroutines and the first Create. The standard cmd starts
with `RequireAtomicStorage=true` and FileSnapshot. Atomic with nil is allowed
only for empty R, boundary (-1,-1), and a full log starting at 0 or an empty
log. Nonempty R requires exactly its SnapshotID: data, index/term,
configuration and the contiguous suffix are checked before Restore.
A missing or corrupt base fails startup; no newer or older snapshot is
substituted automatically. Normal startup never migrates data.

FileStorage reports the entire S/R/L packet size in LogWriteResult. PersistV2
LogWrites/LogBytesWrittenSum include State packets; NLogPersist counts calls
with a log change or an actual written packet, and NScalarOnly counts the
remaining calls. These are not Raft entry or Sync counts. MapStorage returns
zero file counters. Existing StorageFileSyncNs/StorageDirSyncNs durations
cover scalar Set operations, not packet Sync. After startup an unchanged X
requires 0 write/sync; a normal Append/State uses one packet and one file Sync,
without Rename/SyncDir. Base and startup have separate stabilization cycles.
Only the store implements the 4096-State threshold: the next changing operation
creates Base. Primary test clusters use atomic storage; named legacy regressions retain
compatibility coverage.

`commitIndex`, `lastApplied` and `fsmAppliedIndex` are volatile. After startup,
they are initialized from the snapshot boundary or initial state; the protocol
re-establishes knowledge of suffix commitment. This does not imply loss of
committed history. Entries must not be applied merely because they are found
on disk. Replaying history after restoring a snapshot differs from a client
submitting the command again; neither arbitrary FSMs nor CAS are assumed
idempotent.

The legacy v3 loader accepts complete packets only; an allowed incomplete
last packet after a complete base is discarded. A complete corrupt packet is
not hidden by this truncation. Legacy startup restores a snapshot and checks its
relationship with the log; the current implementation may update the scalar
boundary from a newer snapshot. Refusing an inconsistent set does not prove
that recovery remains sufficient after every interruption. Atomic storage selects the exact WAL-referenced base; final repeated-crash
qualification remains subsequent D-ACID-3 work.

File durability assumes that the medium honors completed synchronizations
and preserves previously durable data; a new or replaced file name requires
directory synchronization. `MapStorage` provides no file durability.
Killing a process is not a physical power-loss test. In particular, current
snapshot Close synchronizes files and the temporary directory before rename,
then the snapshots directory after rename. These software checks do not
physically qualify a particular storage device. Retain=2 alone does not
ensure a sufficient suffix for an older snapshot.

**FSM ordering and reader ownership:** Apply/ApplyBatch, Snapshot and
InstallSnapshot Restore execute sequentially in runFSM. Startup Restore
runs before goroutines start. Installation persists the new base before
Restore and publishes the FSM applied index after successful completion.
Queued entries covered by the snapshot are not applied again; their futures
complete with ErrLeadershipLost without a fabricated response. A new
snapshot captures the configuration at its actual applied index, rather
than a later queued configuration.

CM passes a reader wrapper that a custom FSM (including KVService) may close.
The underlying Close runs exactly once and its first result is preserved.
CM checks that result even if the FSM already closed the reader. Restore
and Close errors are retained together. An error after Restore starts
terminates the process because an arbitrary partially changed FSM cannot
be rolled back. Rejection/close errors before Restore starts return normally.

The reader must not be retained after Restore, read in the background or
asserted to a concrete file type; Read/Close are not concurrent. The sender
owns closing before handoff; only runFSM owns it afterwards. Stop ends the
sender's wait but waits for the callback and cannot cancel a stuck FSM.
A long Install remains synchronous in the single RPC reader; concurrent
handling of further AE/RequestVote is not promised.

The barrier applies to both atomic and legacy profiles. Atomic storage writes
the snapshot reference and suffix in one WAL transition. The leader opens
only the active ID. `snapshotMu` protects selection/Open and actual
Close → WAL → Reap; network I/O and Persist run outside it. Cleanup errors
are returned and logged without rolling back the new recovery set.

**FSMSnapshot.Persist:** CM supplies a staging sink that writes a temporary
object. Its Close ends input and preserves the first error without publishing
the snapshot. Repeated Close does not publish it; Write after Close fails;
Cancel prevents publication. CM performs the actual Close after Persist
returns and the snapshot is revalidated. FSM must not look up the object
through List/Open until take completes. A regular SnapshotStore.Create sink
still publishes on its own Close. Release runs exactly once, including failures.

**TCP InstallSnapshot:** the sender writes the entire body before reading a response.
A logically early term rejection or successful no-op is therefore sent
after consuming exactly the declared valid body (0 < DataSize ≤ 1 GiB),
outside `cm.mu` and the snapshot lock. The term is then checked again; a received
higher term makes the leader step down, and a received same-term Success advances
nextIndex/matchIndex. TCP uses one absolute
`snapshotResponseTimeout(DataSize)` window from header decoding through the
response, including RPC enqueueing; reads do not extend it. After checked
Encode/Flush, the connection is closed and never returned to the pool. An invalid
size, short/excess body, network interruption, expired window, or shutdown may
produce a transport error without delivering a meaningful response; this is
distinct from a normal term rejection/no-op. Existing backoff limits retry
frequency, not the total number of attempts. The synchronous RPC reader remains
occupied while discarding the remainder; the window does not cancel arbitrary
file operations or FSM callbacks.

**D-ACID-3 recovery condition:** on 2026-11-13, the owner accepted
refusing a full-size corrupt batch **on condition** that recovery from a trusted
source is defined. The procedure requires a verified healthy quorum, verified
source provenance, and a complete snapshot/configuration/suffix through an
acknowledged boundary. The damaged directory is preserved; the replacement uses
a new ID already committed as a Nonvoter, a full copy of a stopped source, and
normal protocol catch-up. The old ID must not start with a truncated or empty
database. Offline copying may temporarily remove the available quorum; the
source must return before further membership changes. Unknown provenance,
missing quorum, or an insufficient copy causes refusal, without promising to
recover lost history. There is no built-in cluster UUID; local control and offline
preparation are implemented (sections 17–18). **ACCEPTED_WITH_CONDITION** records
the owner's answer; the condition and final qualification stay open until
independent review of M36/M37 evidence.

End-to-end qualification of acknowledged HTTP changes (D3-G5) is deferred to
D-ACID-4. This limits the verification program; it neither withdraws existing
HTTP guarantees nor asserts that successful operations are lost.

## 9. Membership

```go
func (cm *ConsensusModule) AddVoter(id ServerID, addr ServerAddress) IndexFuture
func (cm *ConsensusModule) AddNonvoter(id ServerID, addr ServerAddress) IndexFuture
func (cm *ConsensusModule) DemoteVoter(id ServerID) IndexFuture
func (cm *ConsensusModule) RemoveServer(id ServerID) IndexFuture
func (cm *ConsensusModule) GetConfiguration() ConfigurationFuture
```

`AddVoter` adds a voting server or updates an existing one's address;
`AddNonvoter` — a non-voting one; `DemoteVoter` demotes a voter to a
non-voter; `RemoveServer` removes a server from the configuration.
`GetConfiguration` returns the current configuration: latest for the leader,
committed for a follower. Membership changes go through a `LogConfiguration`
entry in the log.

The membership-change command type:

```go
type ConfigurationChangeCommand int

const (
	AddVoter ConfigurationChangeCommand = iota + 1
	AddNonvoter
	DemoteVoter
	RemoveServer
)
```

Current configuration encoding for the log uses gob. TASK-1025 proposes
CFC1 only after independently confirmed C=GO; the function signatures below
remain unchanged. New writers would return CFC1, while readers would also
accept legacy gob. Existing LogConfiguration.Data is not rewritten.
The public scalar Get/Set byte contract remains gob-int-compatible through
the proposed GSI1 implementation; external providers need no silent migration.
See the [proposed format/API boundaries](TASK-1025-codec-contract.md).

```go
func EncodeConfiguration(c Configuration) ([]byte, error)
func DecodeConfiguration(data []byte) (Configuration, error)
```

## 10. Snapshots

> TASK-1025 is PROPOSED, not implemented: metadata (M), KV snapshot bodies (K),
> and the TCP envelope (T) are evaluated independently. External FSM bytes remain
> opaque. RRPC1 would stream Install bodies with the existing single-reader,
> deadline and reply-after-persistence contract. Snapshot IDs remain immutable;
> exact WAL selection, the FSM barrier and reader ownership do not change.
> [Transition and recovery proposal](TASK-1025-codec-contract.md).


```go
func (cm *ConsensusModule) SetSnapshotConfig(threshold, trailing int, interval time.Duration)
```

`SetSnapshotConfig` (`raft_cm_snapshot.go`) updates the snapshot
parameters (entry-count threshold, trailing-log count, check interval) and
signals the snapshot loop to check whether a snapshot is due.

The snapshot infrastructure — transparent aliases from
`pkg/raft/contract` (details in section 13 and the godoc of
`SnapshotStore`):

- `SnapshotStore` — snapshot storage: `Create`, `List`, `Open`;
- `FSMSnapshot` — a state-machine snapshot: `Persist(SnapshotSink) error`,
  `Release()`;
- `SnapshotSink` — the snapshot data sink (`io.WriteCloser` plus `ID`,
  `Cancel`);
- `SnapshotMeta` — snapshot metadata (index, term, configuration, size).

## 11. The Server type

`Server` is a thin wrapper over the transport and the consensus module for
compatibility with `cmd/main.go` and `pkg/kvservice`.

```go
func New(cfg *Config, ready <-chan any) *Server
```

`New` (`server.go`) creates a server from the configuration;
precondition — `cfg.Transport != nil` (panic on violation, same as in
`NewConsensusModule`).

```go
func (s *Server) Serve()
func (s *Server) Apply(cmd []byte, timeout time.Duration) ApplyFuture
func (s *Server) ConnectToPeer(peerID int, addr net.Addr) error
func (s *Server) ConnectToPeerWithTimeout(peerID int, addr net.Addr, _ time.Duration) error
func (s *Server) DisconnectPeer(peerID int) error
func (s *Server) DisconnectAll()
func (s *Server) GetListenAddr() net.Addr
func (s *Server) IsLeader() bool
func (s *Server) VerifyLeader() Future
func (s *Server) Shutdown()
```

`Serve` creates the consensus module over the transport, normalizes the
timers (values <= 0 are replaced with defaults), validates them with
`ValidateTiming` (immediate failure on violation), and applies the
snapshot parameters. `ConnectToPeerWithTimeout` stores the peer's address
in the transport (connection is lazy, at the first RPC; the timeout
argument is ignored), `ConnectToPeer` is its shorthand. `DisconnectPeer`
disconnects a peer, `DisconnectAll` — all peers. `GetListenAddr` returns
the transport's listen address; `IsLeader` — the leader flag (via
`Report`). `Shutdown` stops the server: `cm.Stop()` (joining the
goroutines), then closing the transport.

## 12. Configuration and contracts

### Config

```go
type Config struct {
	ApplyBatchInterval time.Duration
	Fsm FSM
	HeartbeatTimeout time.Duration
	PeerAddresses map[int]net.Addr
	PeerIds       []int
	ServerID      int
	ReelectionTimeout time.Duration
	SnapshotInterval time.Duration
	SnapshotStore SnapshotStore
	SnapshotThreshold int
	Storage Storage
	TickerTimeout time.Duration
	Transport TransportManager
}
```

Configuration for creating a new server. Timer fields and snapshot
parameters with value 0 are replaced with defaults; `SnapshotStore == nil`
disables snapshots; `Transport` is created by the caller (precondition of
`New`/`Serve`).

### TimerConfig

```go
type TimerConfig struct {
	ApplyBatch time.Duration
	Heartbeat time.Duration
	Reelection time.Duration
	Ticker time.Duration
}
```

The node's timing parameters; a zero or negative value means the default of
the corresponding `Default*` constant. Validated by `ValidateTiming`.

### TraceConfig and SetTrace

```go
type TraceConfig struct {
	Level int
	LogFile string
}
func SetTrace(cfg TraceConfig) error
```

`SetTrace` configures consensus-module tracing: the verbosity threshold
`Level` (0 — disabled) and the output destination `LogFile` (empty string —
the standard logger). Strict set-once contract: a successful call is
possible exactly once per process and only before the first consensus
module is created; any repeated call (including after module creation) is a
deterministic error. An I/O error does not consume the configuration
window.

### CommitEntry

```go
type CommitEntry struct {
	Data  []byte
	Index int
	Term  int
}
```

The data Raft sends to the commit channel: the command bytes, the log
index, and the term of the commitment. `Data` is read-only: the consumer
may retain the slice but must make its own copy to modify it.

### CMState

The node's role type — see section 6 (`Follower`/`PreCandidate`/`Candidate`/
`Leader`/`Dead`, method `String()`).

### CommitChannelFSM (test-only)

```go
type CommitChannelFSM struct{ /* ... */ }
func NewCommitChannelFSM(commitChan chan<- CommitEntry) *CommitChannelFSM
func (f *CommitChannelFSM) Apply(log *LogEntry) any
func (f *CommitChannelFSM) Restore(_ io.ReadCloser) error
func (f *CommitChannelFSM) Snapshot() (FSMSnapshot, error)
```

A wrapper turning a commit channel into an `FSM` for backward compatibility
with the test infrastructure: it forwards `log.Data` to the channel
without copying. By then the caller's original buffer has already been
detached by the copy in `Apply`, and the published bytes are immutable
(`raft_fsm.go`). Test-only: while the node is alive the channel must have a reader (`Apply`
must not block forever, otherwise `Stop` hangs).

## 13. Interfaces

```go
type FSM interface {
	Apply(*LogEntry) any
	Snapshot() (FSMSnapshot, error)
	Restore(io.ReadCloser) error
}
```

The client's state machine: `Apply` applies a committed entry, `Snapshot`
returns a state snapshot (fast capture; serialization happens in
`FSMSnapshot.Persist`), `Restore` restores the state from a snapshot,
resetting the previous one. The FSM receives a copy of the `LogEntry`
struct (`raft_cm_apply.go`), but the `Data` bytes are shared with the log
and the transport and are read-only: the FSM, including in `ApplyBatch`,
does not modify `Data`. The `FSM`, `BatchingFSM`, and `ApplyFuture`
signatures did not change with the move to `[]byte`: the result of `Apply`
is still `any`.

```go
type BatchingFSM interface {
	FSM
	ApplyBatch([]*LogEntry) []any
}
```

An optional `FSM` extension for group application of entries: the response
slice length must equal the input length, otherwise all futures of the
batch fail with `ErrBatchFSMResponseMismatch`.

```go
type Storage interface {
	Set(key string, value []byte)
	Get(key string) ([]byte, bool)
	HasData() bool
}
```

A key-value persistent storage provider; `Set` stores a copy, `Get` returns
a defensive copy.

```go
type Transport interface {
	Consumer() <-chan RPC
	AppendEntries(ServerID, AppendEntriesArgs) (AppendEntriesReply, error)
	RequestVote(ServerID, RequestVoteArgs) (RequestVoteReply, error)
	RequestPreVote(ServerID, RequestPreVoteArgs) (RequestPreVoteReply, error)
	TimeoutNow(ServerID, TimeoutNowRequest) (TimeoutNowResponse, error)
	InstallSnapshot(ServerID, InstallSnapshotRequest, io.Reader) (InstallSnapshotResponse, error)
	AppendEntriesPipeline(ServerID) (AppendPipeline, error)
	SetHeartbeatHandler(func(RPC))
	LocalAddr() ServerAddress
}
```

The network-layer abstraction: sending RPCs to peers and receiving incoming
RPCs via `Consumer()`. All methods are safe for concurrent use; after the
transport is closed the methods return `contract.ErrRaftShutdown`.
`AppendEntries` and `RequestVote` are blocking; `RequestPreVote` and
`InstallSnapshot` in the current transport implementation return
`contract.ErrNotImplemented` for the unsupported branches.

```go
type TransportManager interface {
	Transport
	Connect(peerID ServerID, addr string)
	Disconnect(peerID ServerID)
	DisconnectAll()
	Close()
}
```

A transport with connection management: the peer address book and closing.
The implementation is `TCPTransport` in `pkg/raft/transp` (a leaf package,
not covered by this reference).

```go
type AppendPipeline interface {
	AppendEntries(AppendEntriesArgs) (AppendEntriesReply, error)
	Consumer() <-chan RPCResponse
	Close() error
}
```

Pipelined `AppendEntries` sending without waiting for replies; obtaining a
pipeline currently returns `contract.ErrNotImplemented`.

## 14. Future hierarchy

```go
type Future interface {
	Error() error
	ErrorCh() <-chan error
}
type IndexFuture interface {
	Future
	Index() int
}
type ApplyFuture interface {
	IndexFuture
	Response() any
}
type ConfigurationFuture interface {
	IndexFuture
	Configuration() Configuration
}
type LeadershipTransferFuture interface {
	Future
}
```

`Future` — an asynchronous operation: `Error` is the blocking wait for the
error, `ErrorCh` is the error channel for a `select` without extra
goroutines. `IndexFuture` adds the log index; `ApplyFuture` — the state
machine response; `ConfigurationFuture` — the cluster configuration;
`LeadershipTransferFuture` awaits the result of a leadership transfer
(returned by `LeadershipTransfer`, see above).

```go
type SnapshotFuture struct{ /* ... */ }
func (d *SnapshotFuture) Error() error
func (d *SnapshotFuture) ErrorCh() <-chan error
```

The public future of a user-initiated snapshot request.

## 15. RPC structures and domain types

All types listed below are transparent aliases of declarations from
`pkg/raft/contract` (`aliases.go`); the owner is the `contract` package.

| Type                                                 | Owner    | Purpose                                                                                    |
|------------------------------------------------------|----------|--------------------------------------------------------------------------------------------|
| `RPCHeader`                                          | contract | Common RPC header: protocol version and sender identifier.                                 |
| `WithRPCHeader`                                      | contract | Interface for obtaining the `RPCHeader` from an RPC message.                               |
| `RequestVoteArgs` / `RequestVoteReply`               | contract | Arguments and reply of the vote request.                                                   |
| `RequestPreVoteArgs` / `RequestPreVoteReply`         | contract | Arguments and reply of the pre-vote.                                                       |
| `AppendEntriesArgs` / `AppendEntriesReply`           | contract | Arguments and reply of the append-entries call (including the conflict-resolution fields). |
| `InstallSnapshotRequest` / `InstallSnapshotResponse` | contract | Snapshot installation request and reply.                                                   |
| `TimeoutNowRequest` / `TimeoutNowResponse`           | contract | Immediate-election request and reply (leadership transfer).                                |
| `RPC`                                                | contract | Incoming RPC request from `Consumer()`: command, data stream, reply channel.               |
| `RPCResponse`                                        | contract | RPC response: `Reply` or `Error`.                                                          |
| `LogEntry`                                           | contract | Log entry: index, term, type, data `Data []byte`.                                          |
| `LogType`                                            | contract | Log entry type (see section 1).                                                            |
| `Configuration`                                      | contract | Cluster composition.                                                                       |
| `ConfigServer`                                       | contract | One server of the configuration: identifier, address, suffrage.                            |
| `ServerSuffrage`                                     | contract | Suffrage: `Voter`/`Nonvoter`.                                                              |
| `ServerID`                                           | contract | Server identifier.                                                                         |
| `ServerAddress`                                      | contract | Server address (string).                                                                   |

## 16. Utilities

```go
func ValidateTiming(tc TimerConfig) error
func EncodeConfiguration(c Configuration) ([]byte, error)
func DecodeConfiguration(data []byte) (Configuration, error)
func SetTrace(cfg TraceConfig) error
func IsNilInterface(v any) bool
func RandomInt(m int64) (int64, error)
```

- `ValidateTiming` — timer validation (section 2);
- `EncodeConfiguration` / `DecodeConfiguration` — configuration encoding to
  and from gob (section 9);
- `SetTrace` — tracing configuration (section 12);
- `IsNilInterface` — true for an empty interface and for a typed nil (nil
  pointer, nil channel, etc.), detected via reflection; used as the
  precondition of `NewConsensusModule` and `New`;
- `RandomInt` — a uniformly distributed integer from a range.

## 17. Local maintenance and the source checkpoint

`Server.RecoveryControl(ctx, RecoveryRequest) (RecoveryResult, error)` and the
same method on `KVService` form a local facade over the existing CM paths for
AddNonvoter, RemoveServer, AddVoter and VerifyLeader. There is no new Raft RPC or
administrative HTTP API. Ordinary methods keep their behavior. Expected term,
stable configuration and self-removal checks run again when the leader loop
accepts the configuration entry. Acceptance and cancellation are coordinated;
an unconfirmed result after acceptance is `unknown`.

`raftkv -maintenance-stdin` requires an existing, nonempty valid atomic v4 data
directory and the original ID. Inspection before transport construction does not
normalize files. HTTP/pprof are disabled; ordinary Raft RPC remains active.
`-upgrade-storage`, a negative `-number` and a nonempty `-pprof-addr` conflict
with this mode. Periodic statistics are disabled; results go to stdout, logs to
stderr, and traces to configured files. EOF shuts the node down; SIGINT/SIGTERM
interrupt waiting for stdin. Example for a healthy source (verify paths, IDs and
addresses against the operator's inventory):

```sh
raftkv -maintenance-stdin -number=1 -data-dir=/srv/raft/node-1 \
  -rpc-addr=10.0.0.1:9991 -peers=2=10.0.0.2:9992,3=10.0.0.3:9993,4=10.0.0.4:9994
```

Configure the address of the new, never previously used ID on all healthy
processes first. Pause client writes and other membership changes during the
procedure. A healthy quorum of the current committed configuration is required.

Input is one JSON object per line, at most 64 KiB, with one operation at a time.
Unknown fields and operations are rejected. `requestID` contains 1–128 bytes;
`timeout` is an integer in 1–300000 milliseconds (`time.Duration` in Go).
`expectedTerm`, `expectedConfigIndex`, and `serverID` are nonnegative integers,
required for membership operations and seal-source.

| operation | Fields beyond requestID/timeout/operation | Action |
| --- | --- | --- |
| status | None | Independent copies of state and both configurations |
| verify | None | Quorum leadership verification |
| add-nonvoter | expectedTerm, expectedConfigIndex, serverID, address | Commit a Nonvoter |
| remove | expectedTerm, expectedConfigIndex, serverID | Remove a member; self-removal is forbidden |
| promote | expectedTerm, expectedConfigIndex, serverID, address | Commit a Voter |
| seal-source | expectedTerm, expectedConfigIndex, serverID | Verify and stop the source; serverID is the replacement ID |

`address` must be nonempty. Extra operation fields in status/verify are rejected.
These are individual request examples; term 8 and index 42 are placeholders.
Use the current status response before changing membership:

```json
{"operation":"status","requestID":"inspect-1","timeout":2000}
{"operation":"verify","requestID":"verify-1","timeout":5000}
{"operation":"add-nonvoter","requestID":"add-4","expectedTerm":8,"expectedConfigIndex":42,"serverID":4,"address":"10.0.0.4:9994","timeout":10000}
```

After a successful AddNonvoter, check its `index`, stable committed/latest
configurations and the new member's role. Use the **new** committedIndex for seal:

```json
{"operation":"seal-source","requestID":"seal-4","expectedTerm":8,"expectedConfigIndex":43,"serverID":4,"timeout":300000}
```

The result includes `requestID`, `outcome` (`success`, `error`, `unknown`), an
English `error` on failure, the `index` of a confirmed membership operation,
and `status`. Status contains serverID, term, role, committed/committedIndex,
latest/latestIndex, commitIndex, appliedIndex, snapshot/snapshotIndex/snapshotTerm,
and matchIndex. Nested Configuration and SnapshotMeta retain their Go field names.
Status is an observation, not proof of leadership. On deadline expiry it may be
the last available observation taken **before** the operation. After unknown or a
lost response, request a fresh status, verify leadership and reconcile the actual
committed membership. `requestID` is not a durable deduplication key. There are
no automatic retries; blind retries are forbidden.

Seal verifies leadership, captures C=commitIndex under the same expected term
and stable configuration, waits for appliedIndex≥C, and fully stops the node.
Polling never raises C. Read-only inspection then validates log.dat, the exact
active snapshot referenced by the WAL, CRC, metadata, configuration and the
continuous suffix through C. The new ID must remain a Nonvoter. A short suffix,
different configuration or corruption is rejected without repairing the source.

Success includes `manifestPath` and SHA-256 in `manifestHash` only after writing,
syncing and closing the manifest, then syncing its parent directory. Manifest v1
is stored **next to** the source directory as
`<absolute-data-dir>.recovery-<SHA256(requestID)>.json`; existing files are never
overwritten. It records SourceID, ReplacementID, ProgramRevision (HEAD from build
VCS metadata), ProgramModified, UTC time, Checkpoint, Source.State/Snapshot,
FirstLogIndex/LastLogIndex, and Source.Files: relative paths and SHA-256 hashes
of the sufficient set (log.dat and the active snapshot's state.bin/meta.dat).
Other old/temporary snapshots are not manifest recovery bases. A build without
VCS revision cannot seal. C does not become persistent commitIndex and does not
permit applying an arbitrary log suffix.

After Stop, the source does not write S/R/L and the mode exits. Failure after
Stop returns unknown and leaves the source stopped; a manifest may be absent or
incomplete and must not be treated as a confirmed export. Deadlines bound protocol
waits but do not cancel arbitrary FSM or filesystem calls. The library facade
requires FileStorage or a compatible ReadRecoverySet/PublishRecoveryManifest
provider; inspection does not call LoadState.

In a three-Voter cluster with one damaged member, stopping the healthy source
leaves **1/3**, an intentional period of unavailability. Restart the source with
its original directory/ID in `-maintenance-stdin`, **without HTTP**. Do not promote
or remove members before quorum returns and verify succeeds. CRC/hashes cannot
prove cluster membership, configuration history or that an ID was never used;
these depend on the trusted operator's inventory. Without quorum, this procedure
does not authorize recovery from an old backup.

Preparing and starting the copy under a new ID is described in section 18.
Seal-source alone does not complete replacement of a damaged instance.

## 18. Verified replacement of a damaged instance

The implemented offline mode is `-prepare-replacement=<manifest>` with required
`-replacement-source`, `-replacement-destination`, `-replacement-id` and
`-replacement-inventory`. The first maintenance start uses
`-replacement-manifest=<manifest>`, the same ID and independent inventory.
The source is a stopped healthy node after `seal-source`; the new ID is already
a committed Nonvoter. Preparation starts no Raft/HTTP and does not edit the source.
The activation marker is persisted before transport. Subsequent startup retains
the same ID and validates the current v4 set without applying original WAL hashes.

The [operator procedure](RECOVERY-replacement-en.md) specifies the independent
inventory, all 11 steps, commands and failure branches. There is no recovery
without quorum, empty fallback or reuse of the damaged identity. The source
returns in maintenance mode without HTTP before further membership changes;
the 1/3 outage is explicit. SA-1183 still requires independent review of M36/M37
evidence; the tool's existence alone does not fulfill that condition.

## Version synchronization

The Russian version (`docs/API-ConsensusModule.md`) is the primary one. The
English twin `docs/API-ConsensusModule-en.md` is updated in the same task as
any change of facts in the Russian version (a signature, a constant, an
error message, a bounds table). Changing only the English version without
changing the Russian one is not allowed, except for translation-quality
fixes.
