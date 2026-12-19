package raft

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

type atomicRecordingStorage struct {
	AtomicStorage
	writes      []StateWrite
	legacyCalls int
	loadErr     error
}

func (s *atomicRecordingStorage) StoreState(write StateWrite) LogWriteResult {
	s.writes = append(s.writes, write)
	return s.AtomicStorage.StoreState(write)
}
func (s *atomicRecordingStorage) Set(key string, value []byte) {
	s.legacyCalls++
	s.AtomicStorage.Set(key, value)
}
func (s *atomicRecordingStorage) LoadState() (PersistentState, []LogEntry, error) {
	if s.loadErr != nil {
		return PersistentState{}, nil, s.loadErr
	}
	return s.AtomicStorage.LoadState()
}

type legacyOnlyStorage struct{ LogStorage }

func newAtomicStorageCM(storage LogStorage) *ConsensusModule {
	cm := &ConsensusModule{storage: storage, id: 1, peerIds: []int{2, 99}}
	cm.cmState.state = Follower
	cm.cmState.votedFor = -1
	cm.cmState.lastSnapshotIndex = -1
	cm.cmState.lastSnapshotTerm = -1
	cm.cmState.lastLogIndex = -1
	cm.cmState.lastLogTerm = -1
	cm.cmState.commitIndex = -1
	cm.cmState.lastApplied = -1
	cm.cmState.fsmAppliedIndex = -1
	cm.cmState.termIndexMap = make(map[int]int)
	cm.markLogRewriteDirtyLocked()
	cm.dirty.mark(dirtyCauseInitial, 0)
	return cm
}

func persistAtomicTest(cm *ConsensusModule, source persistSource) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.persistToStorageLocked(source)
}

func TestAtomicCMProfileMatrix(t *testing.T) {
	for _, provider := range []string{"file", "map", "custom", "legacy-only"} {
		for _, contents := range []string{"empty", "application", "legacy", "atomic"} {
			if provider == "legacy-only" && contents == "atomic" {
				continue
			}
			for _, required := range []bool{false, true} {
				t.Run(provider+"/"+contents+"/required="+itoa(boolInt(required)), func(t *testing.T) {
					var backend AtomicStorage = store.NewMapStorage()
					if provider == "file" {
						backend = store.NewFileStorage(t.TempDir())
					}
					if contents == "application" {
						backend.Set("application", []byte("value"))
					}
					if contents == "legacy" || contents == "atomic" {
						seed := newAtomicStorageCM(backend)
						if contents == "atomic" {
							seed.atomicStorage = backend
						}
						persistAtomicTest(seed, persistSourceTest)
					}
					var storage LogStorage = backend
					if provider == "custom" {
						storage = &atomicRecordingStorage{AtomicStorage: backend}
					}
					if provider == "legacy-only" {
						storage = legacyOnlyStorage{backend}
					}
					// Прежний поставщик сам определяет HasData; прикладные ключи в нём
					// не отделяются от состояния Raft существующим интерфейсом.
					if provider == "legacy-only" && contents == "application" && !required {
						return
					}
					cm := newAtomicStorageCM(storage)
					err := cm.initStorage(required)
					rejected := required && (provider == "legacy-only" || contents == "legacy")
					if (err != nil) != rejected {
						t.Fatalf("initialization = %v, rejected = %v", err, rejected)
					}
					if rejected {
						return
					}
					wantAtomic := contents == "atomic" || required
					if (cm.atomicStorage != nil) != wantAtomic {
						t.Fatalf("atomic = %v, want %v", cm.atomicStorage != nil, wantAtomic)
					}
					persistAtomicTest(cm, persistSourceTest)
					_, _, err = backend.LoadState()
					if wantAtomic && err != nil {
						t.Fatal(err)
					}
					if !wantAtomic && !errors.Is(err, contract.ErrLegacyState) {
						t.Fatalf("legacy mode: %v", err)
					}
				})
			}
		}
	}
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

func TestAtomicCMTransitionsAndRecovery(t *testing.T) {
	for _, provider := range []string{"file", "map"} {
		t.Run(provider, func(t *testing.T) {
			dir := t.TempDir()
			var backend AtomicStorage = store.NewMapStorage()
			if provider == "file" {
				backend = store.NewFileStorage(dir)
			}
			recording := &atomicRecordingStorage{AtomicStorage: backend}
			cm := newAtomicStorageCM(recording)
			if err := cm.initStorage(true); err != nil {
				t.Fatal(err)
			}
			persistAtomicTest(cm, persistSourceAEFinish)
			cm.cmState.currentTerm = 1
			cm.cmState.votedFor = 99
			persistAtomicTest(cm, persistSourceVote)
			entries := []LogEntry{{Index: 0, Term: 1, Type: LogCommand}, {Index: 1, Term: 1, Type: LogCommand, Data: []byte{}}}
			var reply AppendEntriesReply
			if err := cm.AppendEntries(aeArgs(-1, -1, -1, entries), &reply); err != nil || !reply.Success {
				t.Fatalf("append: %+v, %v", reply, err)
			}
			state, loaded, err := backend.LoadState()
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(loaded, entries) {
				t.Fatalf("entries = %#v, want %#v", loaded, entries)
			}
			cm.cmState.currentTerm = 2
			cm.cmState.votedFor = -1
			persistAtomicTest(cm, persistSourceFollowerTerm)
			replacement := aeArgs(0, 1, -1, []LogEntry{{Index: 1, Term: 2, Type: LogCommand, Data: []byte("replacement")}})
			replacement.Term = 2
			if err := cm.AppendEntries(replacement, &reply); err != nil || !reply.Success {
				t.Fatalf("replace: %+v, %v", reply, err)
			}
			state.CurrentTerm, state.VotedFor = 2, -1
			entries[1] = replacement.Entries[0]
			if recording.legacyCalls != 0 {
				t.Fatal("atomic persistence called Set")
			}
			modes := []StateWriteMode{ReplaceLog, KeepLog, ReplaceSuffix, KeepLog, ReplaceSuffix}
			if len(recording.writes) != len(modes) {
				t.Fatalf("writes = %d, want %d", len(recording.writes), len(modes))
			}
			for i, mode := range modes {
				if recording.writes[i].Mode != mode {
					t.Fatalf("mode[%d] = %v, want %v", i, recording.writes[i].Mode, mode)
				}
			}
			if provider == "file" {
				backend = store.NewFileStorage(dir)
			}
			restored := newAtomicStorageCM(backend)
			if err := restored.initStorage(false); err != nil {
				t.Fatal(err)
			}
			if restored.atomicStorage == nil || restored.cmState.currentTerm != 2 || restored.cmState.votedFor != -1 {
				t.Fatal("atomic state not restored")
			}
			if !reflect.DeepEqual(restored.cmState.log, entries) {
				t.Fatalf("restored log = %#v", restored.cmState.log)
			}
			gotState, gotEntries, err := backend.LoadState()
			if err != nil || !reflect.DeepEqual(gotState, state) || !reflect.DeepEqual(gotEntries, entries) {
				t.Fatalf("restored X = %+v, %#v, %v", gotState, gotEntries, err)
			}
			restored.cmState.log[1].Data[0] = 'X'
			_, independent, err := backend.LoadState()
			if err != nil || string(independent[1].Data) != "replacement" {
				t.Fatalf("shared restored data: %v", err)
			}
			if restored.cmState.logPersistMode != logPersistClean || restored.scalarCache.currentTerm.valid {
				t.Fatal("restored persistence cache is not clean")
			}
		})
	}
}

func TestAtomicCMFilePacketMetrics(t *testing.T) {
	dir := t.TempDir()
	backend := store.NewFileStorage(dir)
	cm := newAtomicStorageCM(backend)
	if err := cm.initStorage(true); err != nil {
		t.Fatal(err)
	}
	persistAtomicTest(cm, persistSourceAEFinish)
	if got := cm.persistence.logBytesWrittenSum; got != 120 {
		t.Fatalf("initial Base bytes = %d, want 120", got)
	}
	path := filepath.Join(dir, "log.dat")
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	persistAtomicTest(cm, persistSourceAEFinish)
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) || cm.persistence.logWrites != 1 {
		t.Fatal("unchanged state wrote a packet")
	}
	cm.cmState.currentTerm = 1
	cm.cmState.votedFor = 1
	persistAtomicTest(cm, persistSourceCandidate)
	if cm.persistence.logWrites != 2 || cm.persistence.logBytesWrittenSum != 216 {
		t.Fatal("State packet missing from metrics")
	}
	if cm.cmState.lastLogIndex != -1 || len(cm.cmState.log) != 0 {
		t.Fatal("term/vote created a Raft entry")
	}
	if backend.WriteCount() != 0 {
		t.Fatal("atomic state wrote scalar files")
	}
	snapshot := persistenceSnapshotOf(cm)
	stats := snapshot.document()
	if stats.NLogPersist != 2 || stats.NScalarOnly != 1 {
		t.Fatalf("packet classification: %+v", stats)
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].Name() != "log.dat" {
		t.Fatalf("files = %v", files)
	}
}

func TestAtomicCMRejectsLoadError(t *testing.T) {
	cause := errors.New("injected load failure")
	recording := &atomicRecordingStorage{AtomicStorage: store.NewMapStorage(), loadErr: cause}
	for _, required := range []bool{false, true} {
		cm := newAtomicStorageCM(recording)
		if err := cm.initStorage(required); !errors.Is(err, cause) {
			t.Fatalf("error = %v", err)
		}
	}
	if len(recording.writes) != 0 || recording.legacyCalls != 0 {
		t.Fatal("load error changed storage")
	}
}

func TestAtomicCMManagedSnapshots(t *testing.T) {
	for _, required := range []bool{false, true} {
		backend := store.NewMapStorage()
		seed := newAtomicStorageCM(backend)
		seed.atomicStorage = backend
		persistAtomicTest(seed, persistSourceTest)
		cm := newAtomicStorageCM(backend)
		cm.snapshotStore = store.NewInmemSnapshot()
		if err := cm.initStorage(required); err != nil || cm.atomicStorage == nil || cm.managedSnapshots == nil {
			t.Fatalf("atomic managed selection: %v", err)
		}
	}
	backend := store.NewMapStorage()
	backend.StoreState(StateWrite{Mode: ReplaceLog, State: PersistentState{
		CurrentTerm: 1, VotedFor: -1, LastSnapshotIndex: 0, LastSnapshotTerm: 1,
		SnapshotID: "base", SnapshotConfigIndex: 0,
		SnapshotConfiguration: Configuration{ConfigServers: []ConfigServer{{ID: 1, Address: "one", Suffrage: Voter}}},
	}})
	cm := newAtomicStorageCM(backend)
	if err := cm.initStorage(false); err == nil || !strings.Contains(err.Error(), "unavailable snapshot base") {
		t.Fatalf("missing base: %v", err)
	}
}

func TestAtomicCMConstructorRejectsBeforeStart(t *testing.T) {
	if os.Getenv("RAFT_CM_ATOMIC_REJECT") == "1" {
		newConsensusModule(cmConfig{requireAtomicStorage: true}, 1, nil, &startupRecordingTransport{}, store.NewMapStorage(), newSnapshotTestFSM(), make(chan any), &startupRecordingSnapshots{})
		t.Fatal("constructor unexpectedly returned")
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestAtomicCMConstructorRejectsBeforeStart$")
	cmd.Env = append(os.Environ(), "RAFT_CM_ATOMIC_REJECT=1")
	output, err := cmd.CombinedOutput()
	if err == nil || !bytes.Contains(output, []byte("atomic storage requires managed snapshots")) {
		t.Fatalf("constructor = %v: %s", err, output)
	}
	if bytes.Contains(output, []byte("UNEXPECTED_START")) {
		t.Fatalf("startup occurred before rejection: %s", output)
	}
}

type startupRecordingTransport struct{ stubTransportManager }

func (*startupRecordingTransport) Consumer() <-chan RPC {
	println("UNEXPECTED_START transport")
	return nil
}

type startupRecordingSnapshots struct{ SnapshotStore }

func (*startupRecordingSnapshots) List() ([]*SnapshotMeta, error) {
	println("UNEXPECTED_START snapshots")
	return nil, nil
}

func TestAtomicCMConstructors(t *testing.T) {
	for _, required := range []bool{false, true} {
		t.Run(itoa(boolInt(required)), func(t *testing.T) {
			ready := make(chan any)
			backend := store.NewMapStorage()
			server := New(&Config{ServerID: 1, Storage: backend, Transport: &stubTransportManager{}, Fsm: newSnapshotTestFSM(), RequireAtomicStorage: required, DisableStatsOutput: true}, ready)
			server.Serve()
			close(ready)
			defer server.Shutdown()
			if (server.cm.atomicStorage != nil) != required {
				t.Fatalf("Server lost atomic flag %v", required)
			}
			persistAtomicTest(server.cm, persistSourceTest)
			_, _, err := backend.LoadState()
			if required && err != nil {
				t.Fatal(err)
			}
			if !required && !errors.Is(err, contract.ErrLegacyState) {
				t.Fatalf("default mode: %v", err)
			}
		})
	}
	ready := make(chan any)
	transport := transp.NewInmemTransport("direct")
	cm := NewConsensusModule(1, nil, transport, store.NewMapStorage(), newSnapshotTestFSM(), ready)
	close(ready)
	defer transport.Close()
	defer cm.Stop()
	if cm.atomicStorage != nil {
		t.Fatal("direct constructor changed default profile")
	}
}

func TestAtomicCMInitialLogAndSuffixDeletion(t *testing.T) {
	for _, provider := range []string{"file", "map"} {
		t.Run(provider, func(t *testing.T) {
			var backend AtomicStorage = store.NewMapStorage()
			if provider == "file" {
				backend = store.NewFileStorage(t.TempDir())
			}
			cm := newAtomicStorageCM(backend)
			if err := cm.initStorage(true); err != nil {
				t.Fatal(err)
			}
			cm.cmState.currentTerm = 1
			cm.cmState.log = []LogEntry{{Index: 0, Term: 1, Type: LogNoop}, {Index: 1, Term: 1, Type: LogCommand, Data: []byte("uncommitted")}}
			cm.rebuildLastLogLocked()
			cm.rebuildTermIndexMapLocked()
			persistAtomicTest(cm, persistSourceAEFinish)
			// Записи ведомого сохранены; незавершённая команда остаётся
			// незафиксированной, поэтому её удаление не затрагивает фиксацию.
			cm.cmState.currentTerm = 2
			cm.cmState.votedFor = 2
			persistAtomicTest(cm, persistSourceVote)
			cm.cmState.log = cm.cmState.log[:1]
			cm.rebuildLastLogLocked()
			cm.rebuildTermIndexMapLocked()
			cm.markLogSuffixDirtyLocked(1)
			persistAtomicTest(cm, persistSourceAEFinish)
			state, entries, err := backend.LoadState()
			if err != nil {
				t.Fatal(err)
			}
			if state.CurrentTerm != 2 || state.VotedFor != 2 || len(entries) != 1 || entries[0].Index != 0 {
				t.Fatalf("suffix deletion lost current state: %+v, %+v", state, entries)
			}
		})
	}
}

func TestAtomicCMProtocolSources(t *testing.T) {
	ready := make(chan any)
	transport := transp.NewInmemTransport("single")
	backend := store.NewMapStorage()
	cm := newConsensusModule(cmConfig{requireAtomicStorage: true, disableStatsOutput: true}, 1, nil, transport, backend, newSnapshotTestFSM(), ready)
	close(ready)
	defer transport.Close()
	defer cm.Stop()
	waitForLeader(t, cm, 5*time.Second)
	if err := cm.Apply([]byte("key=value"), time.Second).Error(); err != nil {
		t.Fatal(err)
	}
	snapshot := persistenceSnapshotOf(cm)
	for _, source := range []persistSource{persistSourceCandidate, persistSourceLeaderAppend, persistSourceApply} {
		cell := persistenceCellOf(snapshot, source)
		if cell.logCalls+cell.scalarCalls == 0 {
			t.Fatalf("source %d was not persisted", source)
		}
	}
	state, entries, err := backend.LoadState()
	if err != nil {
		t.Fatal(err)
	}
	if state.VotedFor != 1 || len(entries) < 2 || string(entries[len(entries)-1].Data) != "key=value" {
		t.Fatalf("leader state = %+v, %+v", state, entries)
	}
}

func TestAtomicCMAppendCommitBoundaries(t *testing.T) {
	ready := make(chan any)
	transport := transp.NewInmemTransport("follower")
	recording := &atomicRecordingStorage{AtomicStorage: store.NewMapStorage()}
	cm := newConsensusModule(cmConfig{requireAtomicStorage: true, disableStatsOutput: true}, 1, []int{99}, transport, recording, newSnapshotTestFSM(), ready)
	defer func() { close(ready); cm.Stop(); transport.Close() }()
	var reply AppendEntriesReply
	entries := []LogEntry{{Index: 0, Term: 1, Type: LogCommand, Data: []byte("key=value")}}
	if err := cm.AppendEntries(aeArgs(-1, -1, 0, entries), &reply); err != nil || !reply.Success {
		t.Fatalf("append/commit = %+v, %v", reply, err)
	}
	cm.mu.Lock()
	defer cm.mu.Unlock()
	for _, source := range []persistSource{persistSourceFollowerTerm, persistSourceAECommit, persistSourceApply, persistSourceAEFinish} {
		cell := cm.persistence.cells[source]
		if cell.logCalls+cell.scalarCalls == 0 {
			t.Fatalf("source %d was not persisted", source)
		}
	}
	if recording.legacyCalls != 0 {
		t.Fatal("atomic path called Set")
	}
	if len(recording.writes) != 4 {
		t.Fatalf("persist boundaries = %d, want 4", len(recording.writes))
	}
	if recording.writes[0].Mode != ReplaceLog || recording.writes[1].Mode != ReplaceSuffix || recording.writes[2].Mode != KeepLog || recording.writes[3].Mode != KeepLog {
		t.Fatalf("unexpected persistence transitions: %+v", recording.writes)
	}
}
