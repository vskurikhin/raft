# Byte Data contract: KVC1 command, log v3, and AppendEntries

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

This document describes how log entry data (`LogEntry.Data`) travels from
the KV service HTTP handler to the state machine: the command format, the
on-disk log representation, the AppendEntries network representation, and
error behavior. The code is the primary source; source files are identified in the relevant sections. The procedure for moving an existing cluster is in
[Data-v3-migration-en.md](Data-v3-migration-en.md).

Russian original — [API-Data-v3.md](API-Data-v3.md).

## 1. Data path

```text
HTTP → kvservice: Command → EncodeCommand (once, KVC1 format)
     → Server.Apply([]byte) → ConsensusModule.Apply: own copy
     → LogEntry.Data []byte (immutable ready-made bytes)
       ├─ log: Data version 1 inside log file version 3
       └─ TCP: AppendEntriesBytesV1 carrying the same bytes
     → commit → KV service FSM → DecodeCommand → Command → DataStore
```

- All four HTTP command handlers (`POST /put/`, `/get/`, `/cas/`, `/delete/`) call a
  single function `applyCommand`, which encodes the command exactly once
  and passes the bytes to `Apply` (`pkg/kvservice/kvservice.go`).
- The root `raft` package, `pkg/raft/store`, and `pkg/raft/transp` do not
  import `pkg/kvservice` or `pkg/raft/codec` and do not parse KVC1: the
  log and the transport copy and frame the ready-made bytes rather than
  re-encoding command fields.
- There are no arbitrary Go types in `Data`: the common contract is
  `LogEntry.Data []byte` (`pkg/raft/contract/rpc.go`),
  `CommitEntry.Data []byte` (`raft.go`), `Apply([]byte, time.Duration)`
  (`server.go`, `raft_cm_leader.go`). The former `Apply(any)` and the
  command carrier are not supported.

## 2. Public API

| Symbol | Signature | File |
|---|---|---|
| `Server.Apply` | `func (s *Server) Apply(cmd []byte, timeout time.Duration) ApplyFuture` | `server.go` |
| `ConsensusModule.Apply` | `func (cm *ConsensusModule) Apply(command []byte, timeout time.Duration) ApplyFuture` | `raft_cm_leader.go` |
| `LogEntry.Data` | `Data []byte` | `pkg/raft/contract/rpc.go` |
| `CommitEntry.Data` | `Data []byte` | `raft.go` |
| `FSM.Apply` | `Apply(*LogEntry) any` — unchanged | `raft_fsm.go` |
| `BatchingFSM.ApplyBatch` | `ApplyBatch([]*LogEntry) []any` — unchanged | `raft_fsm.go` |
| `codec.EncodeCommand` | `func EncodeCommand(cmd Command) ([]byte, error)` | `pkg/raft/codec/command.go` |
| `codec.DecodeCommand` | `func DecodeCommand(data []byte) (Command, error)` | `pkg/raft/codec/command.go` |
| `kvservice.EncodeCommand` | `func EncodeCommand(cmd Command) ([]byte, error)` | `pkg/kvservice/command_codec.go` |
| `kvservice.DecodeCommand` | `func DecodeCommand(data []byte) (Command, error)` | `pkg/kvservice/command_codec.go` |

Byte ownership:

- `Apply` copies its input before publishing the entry (`cloneLogData`,
  `raft_cm_leader.go`), preserving the distinction between `nil` and a
  non-nil empty slice. Until `Apply` returns, the caller does not modify
  the buffer; after it returns, the buffer may be modified and reused even
  if the future has not completed yet.
- Published bytes are immutable: the log, the transport, the FSM, and the
  `CommitChannelFSM` consumer only read them; a consumer must make its own
  copy before modifying them (`raft_fsm.go`, `raft.go`).
- The log copies its input into a frame and returns separate bytes on
  read (`pkg/raft/store/log_format.go`, `cloneBytes`). TCP receive creates
  bytes owned by the receiver (`appendEntriesFromWire`,
  `pkg/raft/transp/append_entries_wire.go`). The in-memory transport
  deep-copies entries and `Data` before delivery (`copyAppendEntriesArgs`,
  `pkg/raft/transp/transport_inmem.go`).

Meaning of `nil` and an empty slice. For Raft these are different valid
`LogCommand` data; the meaning comes from the entry type, not the length.
The leader's no-op entry (`LogNoop`) is created with `nil` and never
reaches the FSM. Configuration entries carry the ready-made bytes of
`EncodeConfiguration` (`configuration.go`) and are not passed to the KV
command decoder. The KV service FSM treats both `nil` and an empty slice
in a `LogCommand` entry as a corrupt command (section 5).

## 3. KVC1 command format, version 1

Package `pkg/raft/codec` depends only on the standard library and knows
nothing of service, log, or transport types (`pkg/raft/codec/command.go`).
Type `codec.Command` holds the command fields without the result:
`Kind uint8`, `ID int`, `Key`, `Value`, `CompareValue string`.

The header is 40 bytes, integers are big-endian:

| Offset | Size | Field | Value |
|---|---|---|---|
| 0 | 4 | magic | `"KVC1"` |
| 4 | 1 | version | `1` |
| 5 | 1 | kind | `1` Get, `2` Put, `3` CAS, `4` Delete |
| 6 | 2 | reserved | `0` |
| 8 | 8 | ID | `int64` |
| 16 | 8 | Key length | `uint64` |
| 24 | 8 | Value length | `uint64` |
| 32 | 8 | CompareValue length | `uint64` |
| 40 | — | strings | bytes of Key, Value, CompareValue back to back |

- All three strings are always written, even if the operation does not
  use every field. UTF-8 is not validated.
- Result fields (`ResultValue`, `ResultFound` of `kvservice.Command`) are
  not part of the format: the FSM computes them.
- Before allocating memory for strings the decoder checks: header length,
  magic, version, kind, reserved field, representability of ID as `int`,
  each length against the remaining bytes, and the absence of trailing bytes. Strings
  are copied: the result does not reference the input.
- There is no separate command size limit; the size is computed without
  overflow (`encodedCommandSize`). Outer frame limits are unchanged.

Codec errors (English strings from the code):

| Situation | Text |
|---|---|
| Encoding an unknown kind | `codec: unsupported command kind <n>` |
| Size does not fit in `int` | `codec: command encoding size overflows int` |
| Any decoding error | starts with `codec: invalid command encoding:` followed by: `<n> bytes is shorter than the 40-byte header`, `bad magic`, `unsupported version <n>`, `unsupported command kind <n>`, `reserved field is <n>, want 0`, `ID <n> does not fit in int`, `string <i> length <n> exceeds remaining <m> bytes`, `<n> trailing bytes` |

The KV service adapter (`pkg/kvservice/command_codec.go`) converts
`kvservice.Command` to `codec.Command` and back. The kind is checked
before narrowing: a value outside `CommandGet…CommandDelete` (for example,
257) is rejected with `kvservice: unsupported command kind <n>` rather
than truncated to a supported kind.

## 4. On-disk log

<a id="durability"></a>

Acceptance, persistence, commitment and application boundaries are described
in the [primary Durability section](API-ConsensusModule-en.md#durability),
and application replies in the [HTTP API](API-HTTP-en.md#durability).
In the legacy profile the four persistent scalars in section 7 reside in
separate `<key>.dat` files; v3 does not provide joint atomicity with them.
Atomic v4 is integrated into CM with managed snapshots; the production cmd
uses true+FileStorage+FileSnapshot. The temporary atomic+SnapshotStore rejection
was removed by TASK-1023-1. This describes current code, not completed qualification
or authorization to migrate production data.

v4 preserves Data1/KVC1/RPC. Its 24-byte file header contains RAFTPST\0,
version=4, headerSize=24, eight zero reserved bytes and CRC32C. Each packet has
a 32-byte RLB4 header (kind=1 Base, 2 Append, 3 State; body length and entry
count), complete S/R, entries in the existing representation, and a 12-byte
CRC32C/RLCMIT4\0 footer. All numbers are big-endian. S is four int64 values;
R contains a uint32 ID length, ID, int64 ConfigIndex, uint64 gob(Configuration)
length and configuration bytes. Without a snapshot, ID/config are empty,
ConfigIndex=-1 and the boundary is (-1,-1). Packet size is
96 + len(ID) + len(config) + sum(encoded entry sizes); Base also writes the
24-byte file header. Base contains full L and creates the file; Append adds
a non-empty suffix; State has zero entries. A conflict replaces the file with
Base. A complete invalid packet is rejected; a short tail after complete Base
is normalized with the last accepted S/R/L. LoadState stabilizes the result;
the four archived scalar files never replace v4 fields. Compatibility with v3
uses explicit profiles, with no implicit migration or fallback.

### Explicit v3 → v4 conversion

`raftkv -upgrade-storage -data-dir=<directory>` validates and converts file
storage, then exits without starting transport, HTTP or CM. The library entry
point is `store.UpgradeFileStorageV3(dir, snapshots)`; `nil` selects file
snapshots under `<dir>/snapshots` without creating the directory. Normal startup
does not migrate data. After conversion, atomic startup validates the exact snapshot selected by the WAL
and supports ManagedSnapshotStore; an invalid set is rejected before Restore.

Before an operational transition, stop the entire cluster and client writes,
record the build and make an independent full copy of all directories. A single
writer is a required assumption. Convert nodes separately; a mixed running
cluster is not qualified. Real migration requires a separate owner decision
after review and qualification.

The active snapshot is selected by the exact legacy Index/Term pair, never by
time or maximum index. All final directory metadata, CRC, Size, configuration
and log suffix are checked. Duplicates require identical state bytes and equal
configurations; the smallest ID wins. Ambiguous or corrupt sources are rejected.
Other snapshots and unfinished snapshot directories are preserved.

Before publishing v4, state.bin, meta.dat, the selected ID directory and
snapshots/ are synchronized. Next, `d3-v3-backup/` stores the original log,
present scalar files and `manifest.json` with hashes and the selected basis.
Intent is synchronized first in `d3-v3-backup.tmp/`. A retry compares the source
with the manifest; an unrecognized temporary directory is never removed.
The new v4 Base is published using file Sync, rename and directory Sync.
Old scalar files are retained.

A repeated command on v4 only validates and stabilizes v4; corruption never
triggers fallback to the backup. The backup records provenance and does not
replace an independent full copy: it does not contain snapshot files.
On failure, preserve the source and diagnostic message, keep the cluster
stopped and inspect the mismatch. Cleanup or an invented configuration is
not a repair procedure.

Restoring the old full copy is allowed only before any new node begins any
protocol work: new terms and votes already prohibit rollback, even without
client writes. After activation, use a build supporting v4; reverse conversion
is not provided. Import does not prove that legacy state was never mixed in
the past, nor does it prove physical media durability.

The legacy v3 format is described below.

The log file `log.dat` lives in the node's data directory
(`pkg/raft/store/file_storage.go`); the version 3 format is described at
the top of `pkg/raft/store/log_format.go`:

- a 24-byte file header: magic `"RAFTPST\0"`, version `3`, header size,
  reserved field, CRC-32C;
- batches: a 32-byte header with magic `"RLB3"`, a body of entries
  (index, term, type, dataLength, Data), and a 12-byte footer with
  CRC-32C and the marker `"RLCMIT3\0"`.

An entry's `Data` uses representation version 1: a version byte `1`, a
tag byte, then the payload.

| Tag | Meaning | Rule |
|---|---|---|
| `1` | `nil []byte` | empty payload |
| `2` | non-`nil` `[]byte` | an empty slice of any entry type, or non-empty bytes of an entry other than `LogCommand` |
| `3` | command bytes | only a `LogCommand` entry with a non-empty payload |
| `0`, `4` | reserved | never written by the encoder, rejected by the decoder |

Encoding is canonical (`encodeLogData`): `nil` is tag 1, non-empty
`LogCommand` bytes are tag 3, everything else is tag 2. Live and restored
bytes are therefore compared byte for byte, and re-appending an already
stored suffix after a restart writes no new bytes (`encodedSuffixEqual`,
`pkg/raft/store/log_storage.go`). The `nil`/empty distinction is visible
on disk and survives a restart. The log does not parse tag 3 bytes: the
FSM validates them.

Rejections by the `decodeLogData` decoder (all reported as
`log corruption`): data shorter than two bytes, an unknown Data version,
tags 0, 4, and any unknown tag, extra bytes after tag 1, an empty tag 3,
tag 3 on a non-`LogCommand` entry, a non-empty tag 2 on `LogCommand`.
There is no fallback to gob or arbitrary Go types.

A file whose version is not 3 (including a version 2 log) is rejected
before the file is modified (`checkLogFileHeader`:
`unsupported log version <n>`); `NewFileStorage` terminates the process
via `log.Fatalf` with the `FileStorage:` prefix
(`pkg/raft/store/file_storage.go`). There is no automatic conversion.
`FileStorage` and `MapStorage` share the same Data encoding procedures.

## 5. Command error in the KV service FSM

The FSM (`KVService.Apply`, `pkg/kvservice/kvservice.go`) skips
non-`LogCommand` entries and strictly decodes the command bytes. If the
bytes do not decode:

1. every node (leader and followers) unconditionally, regardless of the
   trace level and `-stats-output`, writes to the standard log the line
   `kvservice: corrupt command index=<index> term=<term> reason=<reason>`;
   the reason is the decoder error text, without payload, key, or values;
2. the entry's result becomes an error wrapping
   `kvservice: corrupt command in log` with the index and the reason; the
   `DataStore` is not modified by this entry;
3. Raft treats the entry as successfully committed and applied:
   `ApplyFuture.Error()` is `nil`, the error is in
   `ApplyFuture.Response()` (`raft_cm_apply.go`);
4. the HTTP handler receives a response that is not a `Command` and
   returns `RespStatus = StatusInvalid` (the existing branch, see
   [API-HTTP-en.md](API-HTTP-en.md));
5. subsequent entries and subsequent `ApplyBatch` elements are applied as
   usual; the applied index keeps advancing.

If `EncodeCommand` rejects a command already in the HTTP handler, the
client receives HTTP 400 and `Apply` is not called (`applyCommand`). The
standard handlers only build supported command kinds.

Limitation. Continuing after a command error is safe only with a single
build across the whole cluster: all healthy nodes equally skip the same
erroneous bytes. The log line detects the event but does not prevent
state divergence under local corruption not caught by CRC.

## 6. Network: AppendEntriesBytesV1

The TCP transport still uses the gob RPC envelope (`tcpRPCRequest`,
`pkg/raft/transp/transport_tcp.go`) with the same connection pools,
timers, and replies. Only the AppendEntries request is sent in a private
network representation (`pkg/raft/transp/append_entries_wire.go`):

- gob name `github.com/vskurikhin/raft.AppendEntriesBytesV1`;
- field `EncodingVersion uint8 = 1`;
- all request fields (`RPCHeader`, `Term`, `LeaderID`, `PrevLogIndex`,
  `PrevLogTerm`, `LeaderCommit`) and, per entry, `Index`, `Term`, `Type`,
  `DataPresent bool`, `Data []byte`.

The presence flag is needed because gob does not distinguish an empty
slice from `nil`. Rules:

| Send | Receive |
|---|---|
| `DataPresent = (Data != nil)` | `false` and length 0 → `nil` |
| | `true` and length 0 → `make([]byte, 0)` |
| | `true` and length > 0 → own copy of the bytes |
| | `false` and length > 0 → error |

The network command payload equals the tag 3 payload on disk. The
transport does not parse KVC1.

Receive-side rejections happen in `handleCommand` before the Raft
handlers, the heartbeat fast path, and the consumer channel:

| Situation | Error text |
|---|---|
| Not an `AppendEntriesBytesV1`, including the former `AppendEntriesArgs` (value or pointer) | `raft: unsupported AppendEntries wire type <T>` |
| `EncodingVersion` 0 or unknown | `raft: unsupported AppendEntries wire version <n>` |
| `DataPresent = false` with non-empty `Data` | `raft: inconsistent AppendEntries Data presence in entry <index>` |

`handleConn` logs `raft: handle conn error: <error>` and closes the
connection; no `AppendEntriesReply` with `Success=false` is sent. A valid
representation is converted to `*contract.AppendEntriesArgs` before the
heartbeat fast-path check.

There are exactly 11 gob registration labels
(`pkg/raft/transp/testdata/wire_labels.txt`). The label
`github.com/vskurikhin/raft.AppendEntriesArgs` is kept only to recognize
and explicitly reject the former representation; registration does not
imply compatibility. The other nine labels are unchanged.

`contract.ProtocolVersion` stays `3`: the incompatibility is expressed by
the new gob name and the representation version, not by the global
protocol number. There is no version negotiation on connect, and a mixed
cluster is not supported.

## 7. What remains in gob

The change removed gob only from command fields in `Data`. Unchanged:

| Data | Format | File |
|---|---|---|
| SnapshotConfiguration in each WAL packet with nonempty R | gob Configuration; the remaining v4 WAL is binary | `pkg/raft/store/atomic_format.go` |
| TCP RPC envelope (`tcpRPCRequest`, replies, other requests) | gob | `pkg/raft/transp/transport_tcp.go` |
| KV snapshot (`map[string]string`) | gob | `pkg/kvservice/datastore.go` |
| Snapshot metadata, `Version = contract.ProtocolVersion` (3) | gob | `pkg/raft/store/file_snapshot_store.go` |
| Persistent scalars (`currentTerm`, `votedFor`, `lastSnapshotIndex`, `lastSnapshotTerm`) | legacy: gob(int) in separate `<key>.dat`; atomic: binary S in v4; compatible Get returns gob(int) | `raft_cm_scalar_cache.go`, `pkg/raft/store/file_storage.go` |
| Cluster configuration | gob `EncodeConfiguration`; in the log — tag 2 of ready-made bytes without re-serialization | `configuration.go` |

These formats have no new version numbers because their bytes did not
change. The change does not eliminate gob from the node entirely.

### TASK-1025 proposal — all areas, not implemented

The current format above remains v4/gob. The [2026-11-16 proposal](TASK-1025-codec-contract.md)
requires independent outcomes for W (R), T (TCP), C (LogConfiguration and
Install Configuration), M (metadata), K (KV body), S (scalars/compatibility).
GO mandates replacement in that area; NO_GO requires measured regression;
UNKNOWN blocks final qualification. New measurements are all NOT RUN.

Candidates: W→CFC1 within final v4; T→RRPC1 for all five RPCs/replies/errors with a streamed body;
C→CFC1; M→SMD1; K→KVS1; S→GSI1, a custom codec retaining existing gob-int bytes.
Versions are independent; KVC1/Data1 remain unchanged. New C/M/K writers retain
readers for old data; committed entries and immutable snapshots are not rewritten.
The only import is v3→final v4; W selects one R reader/writer representation. [Exact schemas](TASK-1025-codec-contract.md)
and [transition/recovery](TASK-1025-codec-contract.md) are proposals,
by extending the existing -upgrade-storage path without another converter. No production migration is performed here.

## 8. Compatibility

- The `Apply(any)` and `Data any` contract is not supported: application
  code passes ready-made bytes.
- Nodes of the previous and the new build are incompatible in
  AppendEntries and log format; a mixed cluster is not supported. The
  transition is done on a clean cluster only
  ([Data-v3-migration-en.md](Data-v3-migration-en.md)).
- A version 2 log cannot be read; a log of the research build containing
  tags 0 or 4 is rejected as well.

## Version synchronization

The Russian version is the primary one. The English version is updated in
the same task as any change of facts in the Russian version
[API-Data-v3.md](API-Data-v3.md).

TASK-1025 proposal (PROPOSED): WAL v4, one direct v3→final-v4 import. W=GO selects only CFC1-R reader/writer; W=NO_GO selects only gob-R; UNKNOWN blocks release. Empty R does not identify a profile: stopped-cluster build inventory is mandatory. The owner accepted a1.05 time bound, reports of every degradation and a total410h cap with notifications before work exceeding1h. This does not prove zero regression. The128/256-pair methodology requires independent review. Outcomes remain UNKNOWN. See the [public contract](TASK-1025-codec-contract.md).
