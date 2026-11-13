package store

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

func initialAtomicState() contract.PersistentState {
	return contract.PersistentState{CurrentTerm: 1, VotedFor: -1, LastSnapshotIndex: -1, LastSnapshotTerm: -1, SnapshotConfigIndex: -1}
}
func atomicBaseFile(t *testing.T, state contract.PersistentState, entries []contract.LogEntry) []byte {
	t.Helper()
	encoded, err := encodeLogEntries(entries)
	if err != nil {
		t.Fatal(err)
	}
	packet, err := encodeAtomicPacket(atomicBase, state, encoded)
	if err != nil {
		t.Fatal(err)
	}
	return append(encodeAtomicHeader(), packet...)
}
func openAtomicMedium(t *testing.T, m *journalMedium) *FileStorage {
	t.Helper()
	fs := newFileStorage("/data", m.writeSeam(), m.readSeam())
	if err := fs.loadAll(); err != nil {
		t.Fatal(err)
	}
	return fs
}
func assertAtomicState(t *testing.T, store contract.AtomicStorage, state contract.PersistentState, entries []contract.LogEntry) {
	t.Helper()
	got, log, err := store.LoadState()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, state) {
		t.Fatalf("state = %+v, want %+v", got, state)
	}
	if len(entries) == 0 {
		entries = []contract.LogEntry{}
	}
	requireSameEntries(t, log, entries)
}

func TestAtomicStorageTransitionsAndOwnership(t *testing.T) {
	state := initialAtomicState()
	file := NewFileStorage(t.TempDir())
	memory := NewMapStorage()
	stores := []contract.AtomicStorage{file, memory}
	log := []contract.LogEntry{{Index: 0, Term: 1, Type: contract.LogCommand, Data: nil}, {Index: 1, Term: 1, Type: contract.LogCommand, Data: []byte{}}}
	for _, store := range stores {
		store.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog, Entries: log})
		assertAtomicState(t, store, state, log)
	}
	state.CurrentTerm = 2
	state.VotedFor = 4
	for _, store := range stores {
		store.StoreState(contract.StateWrite{State: state, Mode: contract.KeepLog})
	}
	appended := contract.LogEntry{Index: 2, Term: 2, Type: contract.LogCommand, Data: []byte("payload")}
	log = append(log, appended)
	for _, store := range stores {
		store.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceSuffix, FromIndex: 2, Entries: []contract.LogEntry{appended}})
		assertAtomicState(t, store, state, log)
		_, loaded, err := store.LoadState()
		if err != nil {
			t.Fatal(err)
		}
		loaded[2].Data[0] = 'X'
		assertAtomicState(t, store, state, log)
	}
	log = log[:1]
	for _, store := range stores {
		store.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceSuffix, FromIndex: 1})
		assertAtomicState(t, store, state, log)
	}
	state.LastSnapshotIndex = 0
	state.LastSnapshotTerm = 1
	state.SnapshotID = "snapshot-0"
	state.SnapshotConfigIndex = 0
	state.SnapshotConfiguration = contract.Configuration{ConfigServers: []contract.ConfigServer{{ID: 1, Address: "node1", Suffrage: contract.Voter}}}
	for _, store := range stores {
		store.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog, Entries: log})
		assertAtomicState(t, store, state, log)
		loaded, _, err := store.LoadState()
		if err != nil {
			t.Fatal(err)
		}
		loaded.SnapshotConfiguration.ConfigServers[0].Address = "changed"
		assertAtomicState(t, store, state, log)
		for key, want := range map[string]int{"currentTerm": 2, "votedFor": 4, "lastSnapshotIndex": 0, "lastSnapshotTerm": 1} {
			raw, ok := store.Get(key)
			if !ok {
				t.Fatal("missing scalar")
			}
			var got int
			if err := gob.NewDecoder(bytes.NewReader(raw)).Decode(&got); err != nil || got != want {
				t.Fatalf("scalar %s = %d, %v", key, got, err)
			}
			raw[0] ^= 255
		}
	}
	assertAtomicState(t, NewFileStorage(file.dir), state, log)
}

func TestAtomicProfileMatrix(t *testing.T) {
	for _, provider := range []string{"file", "memory"} {
		for _, key := range []string{"", "application", "currentTerm", "votedFor", "lastSnapshotIndex", "lastSnapshotTerm", "journal"} {
			t.Run(provider+"/"+key, func(t *testing.T) {
				var store contract.AtomicStorage = NewMapStorage()
				if provider == "file" {
					store = NewFileStorage(t.TempDir())
				}
				if key == "journal" {
					store.RewriteLog(nil)
				} else if key != "" {
					store.Set(key, []byte("value"))
				}
				_, _, err := store.LoadState()
				want := contract.ErrLogNotFound
				if key != "" && key != "application" {
					want = contract.ErrLegacyState
				}
				if !errors.Is(err, want) {
					t.Fatalf("LoadState = %v, want %v", err, want)
				}
				if want == contract.ErrLogNotFound {
					store.StoreState(contract.StateWrite{State: initialAtomicState(), Mode: contract.ReplaceLog})
					assertAtomicState(t, store, initialAtomicState(), nil)
				}
			})
		}
	}
}

func TestAtomicLegacyWritesFatal(t *testing.T) {
	if operation := os.Getenv("RAFT_ATOMIC_FORBIDDEN"); operation != "" {
		var store contract.AtomicStorage = NewMapStorage()
		if os.Getenv("RAFT_ATOMIC_PROVIDER") == "file" {
			store = NewFileStorage(os.Getenv("RAFT_ATOMIC_DIR"))
		}
		store.StoreState(contract.StateWrite{State: initialAtomicState(), Mode: contract.ReplaceLog})
		switch operation {
		case "rewrite":
			store.RewriteLog(nil)
		case "append":
			store.StoreLogEntries(0, nil)
		default:
			store.Set(operation, nil)
		}
		os.Exit(0)
	}
	for _, provider := range []string{"file", "memory"} {
		for _, operation := range []string{"currentTerm", "votedFor", "lastSnapshotIndex", "lastSnapshotTerm", "log", "rewrite", "append"} {
			t.Run(provider+"/"+operation, func(t *testing.T) {
				dir := t.TempDir()
				cmd := exec.Command(os.Args[0], "-test.run=^TestAtomicLegacyWritesFatal$")
				cmd.Env = append(os.Environ(), "RAFT_ATOMIC_PROVIDER="+provider, "RAFT_ATOMIC_DIR="+dir, "RAFT_ATOMIC_FORBIDDEN="+operation)
				out, err := cmd.CombinedOutput()
				if err == nil || !bytes.Contains(out, []byte("atomic storage requires StoreState")) {
					t.Fatalf("fatal = %v: %s", err, out)
				}
				if provider == "file" {
					assertAtomicState(t, NewFileStorage(dir), initialAtomicState(), nil)
				}
			})
		}
	}
}

func TestAtomicCrashPrefixes(t *testing.T) {
	old := initialAtomicState()
	baseEntries := []contract.LogEntry{{Index: 0, Term: 1, Type: contract.LogCommand, Data: []byte("old")}}
	next := old
	next.CurrentTerm = 2
	next.VotedFor = 9
	for _, kind := range []byte{atomicAppend, atomicState} {
		extra := []contract.LogEntry{{Index: 1, Term: 2, Type: contract.LogCommand, Data: []byte("new")}}
		mode := contract.ReplaceSuffix
		if kind == atomicState {
			extra = nil
			mode = contract.KeepLog
		}
		encoded, err := encodeLogEntries(extra)
		if err != nil {
			t.Fatal(err)
		}
		packet, err := encodeAtomicPacket(kind, next, encoded)
		if err != nil {
			t.Fatal(err)
		}
		for keep := 0; keep <= len(packet); keep++ {
			t.Run(fmt.Sprintf("kind%d/prefix%d", kind, keep), func(t *testing.T) {
				m := newJournalMedium()
				m.seedLog("/data", atomicBaseFile(t, old, baseEntries))
				fs := openAtomicMedium(t, m)
				assertAtomicState(t, fs, old, baseEntries)
				m.crashOp = "syncFile"
				m.retainUnsynced = keep
				from := 0
				if mode == contract.ReplaceSuffix {
					from = 1
				}
				fs.mu.Lock()
				_, err := fs.storeStateLocked(contract.StateWrite{State: next, Mode: mode, FromIndex: from, Entries: extra})
				fs.mu.Unlock()
				if err == nil {
					t.Fatal("missing injected error")
				}
				if !reflect.DeepEqual(fs.state, old) {
					t.Fatal("failed write changed cached state")
				}
				m.crashed = false
				m.crashOp = ""
				m.retainUnsynced = 0
				want, entries := old, baseEntries
				if keep == len(packet) {
					want = next
					entries = append(slices.Clone(baseEntries), extra...)
				}
				reopened := openAtomicMedium(t, m)
				assertAtomicState(t, reopened, want, entries)
				m.crash()
				m.crashed = false
				assertAtomicState(t, openAtomicMedium(t, m), want, entries)
			})
		}
	}
}

func TestAtomicIOBudgetAndThreshold(t *testing.T) {
	m := newJournalMedium()
	fs := openAtomicMedium(t, m)
	state := initialAtomicState()
	write := func(w contract.StateWrite, wantBytes uint64, wantTrace []string) {
		t.Helper()
		m.trace = nil
		result := fs.StoreState(w)
		if result.BytesWritten != wantBytes {
			t.Fatalf("bytes = %d, want %d", result.BytesWritten, wantBytes)
		}
		wantWrites := uint64(1)
		if wantBytes == 0 {
			wantWrites = 0
		}
		if result.Writes != wantWrites {
			t.Fatalf("writes = %d", result.Writes)
		}
		if !slices.Equal(m.trace, wantTrace) {
			t.Fatalf("operations = %v, want %v", m.trace, wantTrace)
		}
	}
	baseTrace := []string{"createTmp", "writeHeader", "writePayload", "syncFile", "closeFile", "rename", "syncDir"}
	appendTrace := []string{"openLog", "writeLog", "syncFile", "closeFile"}
	write(contract.StateWrite{State: state, Mode: contract.ReplaceLog}, 120, baseTrace)
	write(contract.StateWrite{State: state, Mode: contract.KeepLog}, 0, nil)
	for i := 0; i < atomicStateLimit; i++ {
		state.CurrentTerm++
		write(contract.StateWrite{State: state, Mode: contract.KeepLog}, 96, appendTrace)
	}
	fs = openAtomicMedium(t, m)
	assertAtomicState(t, fs, state, nil)
	if fs.statePackets != 4096 {
		t.Fatalf("state count = %d", fs.statePackets)
	}
	write(contract.StateWrite{State: state, Mode: contract.KeepLog}, 0, nil)
	state.CurrentTerm++
	write(contract.StateWrite{State: state, Mode: contract.KeepLog}, 120, baseTrace)
	entries := []contract.LogEntry{{Index: 0, Term: state.CurrentTerm, Type: contract.LogCommand, Data: []byte("abc")}}
	encoded, err := encodeLogEntries(entries)
	if err != nil {
		t.Fatal(err)
	}
	write(contract.StateWrite{State: state, Mode: contract.ReplaceSuffix, Entries: entries}, uint64(96+32+len(encoded[0].data)), appendTrace)
}

func TestAtomicFormatRejectsCorruption(t *testing.T) {
	state := initialAtomicState()
	base := atomicBaseFile(t, state, nil)
	// Эти входы намеренно нарушают формат: обычная запись их не создаёт.
	for _, offset := range []int{0, 8, 10, 12, 20, 24, 28, 29, 32, 40, 48, 52, len(base) - 1} {
		t.Run(fmt.Sprint(offset), func(t *testing.T) {
			malformed := bytes.Clone(base)
			malformed[offset] ^= 255
			if _, err := scanAtomicFile(malformed); err == nil {
				t.Fatal("corrupt packet accepted")
			}
		})
	}
	for size := 0; size < len(base); size++ {
		if _, err := scanAtomicFile(base[:size]); err == nil {
			t.Fatalf("incomplete base accepted at %d", size)
		}
	}
	state.CurrentTerm++
	packet, err := encodeAtomicPacket(atomicState, state, nil)
	if err != nil {
		t.Fatal(err)
	}
	bad := bytes.Clone(packet)
	bad[len(bad)-12] ^= 255
	if _, err := scanAtomicFile(append(bytes.Clone(base), bad...)); err == nil {
		t.Fatal("full corrupt tail accepted")
	}
	// Повреждённая длина с правильной CRC заголовка не должна вызвать выделение памяти.
	bad = bytes.Clone(packet)
	binary.BigEndian.PutUint64(bad[8:16], ^uint64(0))
	sum := crc32.Checksum(bad[:24], _crc32c)
	sum = crc32.Update(sum, _crc32c, bad[28:32])
	binary.BigEndian.PutUint32(bad[24:28], sum)
	if _, err := scanAtomicFile(append(bytes.Clone(base), bad...)); err == nil {
		t.Fatal("overflow length accepted")
	}
}

func TestAtomicIgnoresOnlyArchivedScalars(t *testing.T) {
	dir := t.TempDir()
	fs := NewFileStorage(dir)
	fs.StoreState(contract.StateWrite{State: initialAtomicState(), Mode: contract.ReplaceLog})
	for _, key := range []string{"currentTerm", "votedFor", "lastSnapshotIndex", "lastSnapshotTerm"} {
		if err := os.WriteFile(filepath.Join(dir, key+".dat"), []byte("corrupt archive"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	assertAtomicState(t, NewFileStorage(dir), initialAtomicState(), nil)
	if err := os.WriteFile(filepath.Join(dir, "application.dat"), []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	reopened := newFileStorage(dir, defaultWriteSeam(), defaultReadSeam())
	if err := reopened.loadAll(); err == nil {
		t.Fatal("corrupt application file ignored")
	}
}

func TestAtomicBaseCrashPoints(t *testing.T) {
	old := initialAtomicState()
	old.CurrentTerm = 3
	oldLog := []contract.LogEntry{{Index: 0, Term: 1, Type: contract.LogCommand}, {Index: 1, Term: 2, Type: contract.LogCommand, Data: []byte("uncommitted")}}
	snapshot := old
	snapshot.LastSnapshotIndex = 1
	snapshot.LastSnapshotTerm = 2
	snapshot.SnapshotID = "prepared"
	snapshot.SnapshotConfigIndex = 0
	snapshot.SnapshotConfiguration = contract.Configuration{ConfigServers: []contract.ConfigServer{{ID: 1, Address: "node1", Suffrage: contract.Voter}}}
	for _, scenario := range []string{"fresh", "fresh-empty", "conflict", "snapshot"} {
		for _, point := range []string{"createTmp", "writeHeader", "writePayload", "syncFile", "closeFile", "rename", "syncDir", ""} {
			t.Run(scenario+"/"+point, func(t *testing.T) {
				m := newJournalMedium()
				if scenario != "fresh" && scenario != "fresh-empty" {
					m.seedLog("/data", atomicBaseFile(t, old, oldLog))
				}
				fs := openAtomicMedium(t, m)
				if scenario != "fresh" && scenario != "fresh-empty" {
					assertAtomicState(t, fs, old, oldLog)
				}
				next, entries := old, []contract.LogEntry{{Index: 0, Term: 1, Type: contract.LogCommand}, {Index: 1, Term: 3, Type: contract.LogCommand, Data: []byte("replacement")}}
				if scenario == "fresh-empty" {
					entries = nil
				}
				if scenario == "snapshot" {
					next = snapshot
					entries = nil
				}
				m.crashOp = point
				fs.mu.Lock()
				_, err := fs.storeStateLocked(contract.StateWrite{State: next, Mode: contract.ReplaceLog, Entries: entries})
				fs.mu.Unlock()
				if (err != nil) != (point != "") {
					t.Fatalf("write error = %v at %s", err, point)
				}
				m.crashed = false
				m.crashOp = ""
				reopened := openAtomicMedium(t, m)
				if point == "" {
					assertAtomicState(t, reopened, next, entries)
				} else if scenario == "fresh" || scenario == "fresh-empty" {
					_, _, err := reopened.LoadState()
					if !errors.Is(err, contract.ErrLogNotFound) {
						t.Fatalf("fresh failure: %v", err)
					}
				} else {
					assertAtomicState(t, reopened, old, oldLog)
				}
			})
		}
	}
}

func TestAtomicRecoveryFailures(t *testing.T) {
	state := initialAtomicState()
	state.CurrentTerm = 2
	base := atomicBaseFile(t, initialAtomicState(), nil)
	packet, err := encodeAtomicPacket(atomicState, state, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tail := range []bool{false, true} {
		for _, point := range []string{"openLog", "createTmp", "writeHeader", "writePayload", "syncFile", "closeFile", "rename", "syncDir"} {
			if (!tail && (point == "createTmp" || point == "writeHeader" || point == "writePayload" || point == "rename")) || (tail && point == "openLog") {
				continue
			}
			t.Run(fmt.Sprintf("tail%t/%s", tail, point), func(t *testing.T) {
				m := newJournalMedium()
				raw := append(bytes.Clone(base), packet...)
				want := state
				if tail {
					raw = raw[:len(raw)-1]
					want = initialAtomicState()
				}
				m.seedLog("/data", raw)
				fs := openAtomicMedium(t, m)
				m.crashOp = point
				if _, _, err := fs.LoadState(); err == nil {
					t.Fatal("startup accepted failed stabilization")
				}
				m.crashed = false
				m.crashOp = ""
				assertAtomicState(t, openAtomicMedium(t, m), want, nil)
				m.crash()
				m.crashed = false
				assertAtomicState(t, openAtomicMedium(t, m), want, nil)
			})
		}
	}
}

func TestAtomicValidation(t *testing.T) {
	valid := initialAtomicState()
	valid.CurrentTerm = 4
	valid.VotedFor = 2
	cfg := contract.Configuration{ConfigServers: []contract.ConfigServer{{ID: 1, Address: "node1", Suffrage: contract.Voter}}}
	snapshot := valid
	snapshot.LastSnapshotIndex = 0
	snapshot.LastSnapshotTerm = 1
	snapshot.SnapshotID = "snap"
	snapshot.SnapshotConfigIndex = 0
	snapshot.SnapshotConfiguration = cfg
	var config bytes.Buffer
	if err := gob.NewEncoder(&config).Encode(cfg); err != nil {
		t.Fatal(err)
	}
	for _, typ := range []contract.LogType{contract.LogCommand, contract.LogNoop, contract.LogConfiguration} {
		entry := contract.LogEntry{Index: 0, Term: 1, Type: typ}
		if typ == contract.LogConfiguration {
			entry.Data = config.Bytes()
		}
		store := NewMapStorage()
		store.StoreState(contract.StateWrite{State: snapshot, Mode: contract.ReplaceLog, Entries: []contract.LogEntry{entry}})
		assertAtomicState(t, store, snapshot, []contract.LogEntry{entry})
	}
	// Эти защитные входы не соответствуют состоянию корректного узла.
	cases := []struct {
		name    string
		state   contract.PersistentState
		entries []contract.LogEntry
	}{
		{"negative term", func() contract.PersistentState { s := valid; s.CurrentTerm = -1; return s }(), nil},
		{"negative vote", func() contract.PersistentState { s := valid; s.VotedFor = -2; return s }(), nil},
		{"term rollback", func() contract.PersistentState { s := valid; s.CurrentTerm = 3; return s }(), nil},
		{"vote reset", func() contract.PersistentState { s := valid; s.VotedFor = -1; return s }(), nil},
		{"vote replaced", func() contract.PersistentState { s := valid; s.VotedFor = 3; return s }(), nil},
		{"missing reference", func() contract.PersistentState { s := valid; s.LastSnapshotIndex = 0; s.LastSnapshotTerm = 1; return s }(), nil},
		{"missing boundary", func() contract.PersistentState { s := valid; s.SnapshotID = "snap"; return s }(), nil},
		{"initial config negative", func() contract.PersistentState { s := snapshot; s.SnapshotConfigIndex = -1; return s }(), nil},
		{"empty config", func() contract.PersistentState {
			s := snapshot
			s.SnapshotConfiguration = contract.Configuration{}
			return s
		}(), nil},
		{"future term", valid, []contract.LogEntry{{Index: 0, Term: 5, Type: contract.LogCommand}}},
		{"missing log start", valid, []contract.LogEntry{{Index: 1, Term: 1, Type: contract.LogCommand}}},
		{"boundary mismatch", snapshot, []contract.LogEntry{{Index: 0, Term: 2, Type: contract.LogCommand}}},
		{"suffix gap", snapshot, []contract.LogEntry{{Index: 2, Term: 2, Type: contract.LogCommand}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := NewMapStorage()
			store.StoreState(contract.StateWrite{State: valid, Mode: contract.ReplaceLog})
			store.mu.Lock()
			err := store.storeStateLocked(contract.StateWrite{State: tc.state, Mode: contract.ReplaceLog, Entries: tc.entries})
			store.mu.Unlock()
			if err == nil {
				t.Fatal("invalid state accepted")
			}
			assertAtomicState(t, store, valid, nil)
		})
	}
}

func TestAtomicFreshDirectoryParents(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "parent", "node")
	fs := NewFileStorage(dir)
	want, err := storageParents(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(want) < 3 || want[0] != dir || want[1] != filepath.Dir(dir) || want[2] != root || want[len(want)-1] != string(filepath.Separator) {
		t.Fatalf("invalid parent chain: %v", want)
	}
	if !slices.Equal(fs.parents, want) {
		t.Fatalf("new parents = %v, want %v", fs.parents, want)
	}
	original := fs.write.syncDir
	var synced []string
	fs.write.syncDir = func(path string) error { synced = append(synced, path); return original(path) }
	fs.StoreState(contract.StateWrite{State: initialAtomicState(), Mode: contract.ReplaceLog})
	if !slices.Equal(synced, append(slices.Clone(want), dir)) {
		t.Fatalf("sync order = %v", synced)
	}
	assertAtomicState(t, NewFileStorage(dir), initialAtomicState(), nil)
}

func TestAtomicInternalGuardsAndLegacyRejection(t *testing.T) {
	state := initialAtomicState()
	fs := NewFileStorage(t.TempDir())
	ms := NewMapStorage()
	fs.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog})
	ms.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog})
	before, err := os.ReadFile(filepath.Join(fs.dir, _logFileName))
	if err != nil {
		t.Fatal(err)
	}
	fs.mu.Lock()
	_, rewriteErr := fs.rewriteLogLocked(nil)
	_, appendErr := fs.storeLogEntriesLocked(0, nil)
	setErr := fs.setLocked("currentTerm", nil)
	fs.mu.Unlock()
	for _, err := range []error{rewriteErr, appendErr, setErr} {
		if !errors.Is(err, errAtomicWrite) {
			t.Fatalf("guard = %v", err)
		}
	}
	ms.mu.Lock()
	rewriteErr = ms.rewriteLogLocked(nil)
	appendErr = ms.storeLogEntriesLocked(0, nil)
	setErr = ms.checkLegacyWriteLocked("votedFor")
	ms.mu.Unlock()
	for _, err := range []error{rewriteErr, appendErr, setErr} {
		if !errors.Is(err, errAtomicWrite) {
			t.Fatalf("guard = %v", err)
		}
	}
	after, err := os.ReadFile(filepath.Join(fs.dir, _logFileName))
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("forbidden write changed file: %v", err)
	}
	assertAtomicState(t, fs, state, nil)
	assertAtomicState(t, ms, state, nil)
	legacyFile := NewFileStorage(t.TempDir())
	legacyMap := NewMapStorage()
	legacyFile.Set("currentTerm", []byte("legacy"))
	legacyMap.Set("votedFor", []byte("legacy"))
	legacyFile.mu.Lock()
	_, err = legacyFile.storeStateLocked(contract.StateWrite{State: state, Mode: contract.ReplaceLog})
	legacyFile.mu.Unlock()
	if !errors.Is(err, contract.ErrLegacyState) {
		t.Fatalf("legacy file = %v", err)
	}
	legacyMap.mu.Lock()
	err = legacyMap.storeStateLocked(contract.StateWrite{State: state, Mode: contract.ReplaceLog})
	legacyMap.mu.Unlock()
	if !errors.Is(err, contract.ErrLegacyState) {
		t.Fatalf("legacy map = %v", err)
	}
}

func TestAtomicMalformedChecksummedPackets(t *testing.T) {
	entry := contract.LogEntry{Index: 0, Term: 1, Type: contract.LogCommand, Data: []byte("x")}
	file := atomicBaseFile(t, initialAtomicState(), []contract.LogEntry{entry})
	// Внешний писатель подделывает CRC: декодер обязан проверить сами поля.
	cases := []struct {
		name   string
		change func([]byte)
	}{
		{"unknown kind", func(p []byte) { p[4] = 4 }},
		{"state with entries", func(p []byte) { p[4] = atomicState }},
		{"extra count", func(p []byte) { binary.BigEndian.PutUint64(p[16:24], 2) }},
		{"negative term", func(p []byte) { binary.BigEndian.PutUint64(p[32:40], ^uint64(0)) }},
		{"id overflow", func(p []byte) { binary.BigEndian.PutUint32(p[64:68], ^uint32(0)) }},
		{"config overflow", func(p []byte) { binary.BigEndian.PutUint64(p[76:84], ^uint64(0)) }},
		{"negative index", func(p []byte) { binary.BigEndian.PutUint64(p[84:92], ^uint64(0)) }},
		{"entry term", func(p []byte) { binary.BigEndian.PutUint64(p[92:100], 2) }},
		{"entry type", func(p []byte) { p[100] = 255 }},
		{"entry reserved", func(p []byte) { p[101] = 1 }},
		{"entry data length", func(p []byte) { binary.BigEndian.PutUint64(p[108:116], ^uint64(0)) }},
		{"data tag", func(p []byte) { p[116] = 255 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bad := bytes.Clone(file)
			packet := bad[24:]
			tc.change(packet)
			sum := crc32.Checksum(packet[:24], _crc32c)
			sum = crc32.Update(sum, _crc32c, packet[28:32])
			binary.BigEndian.PutUint32(packet[24:28], sum)
			binary.BigEndian.PutUint32(packet[len(packet)-12:len(packet)-8], crc32.Checksum(packet[:len(packet)-12], _crc32c))
			if _, err := scanAtomicFile(bad); err == nil {
				t.Fatal("malformed packet accepted")
			}
		})
	}
}

func TestAtomicInputCopiesAndConfigurationMismatch(t *testing.T) {
	state := initialAtomicState()
	state.LastSnapshotIndex = 0
	state.LastSnapshotTerm = 1
	state.SnapshotID = "snapshot"
	state.SnapshotConfigIndex = 0
	state.SnapshotConfiguration = contract.Configuration{ConfigServers: []contract.ConfigServer{{ID: 1, Address: "node1", Suffrage: contract.Voter}}}
	entries := []contract.LogEntry{{Index: 1, Term: 1, Type: contract.LogCommand, Data: []byte("payload")}}
	want := clonePersistentState(state)
	wantEntries := []contract.LogEntry{{Index: 1, Term: 1, Type: contract.LogCommand, Data: []byte("payload")}}
	for _, store := range []contract.AtomicStorage{NewMapStorage(), NewFileStorage(t.TempDir())} {
		state = clonePersistentState(want)
		entries[0].Data = []byte("payload")
		store.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog, Entries: entries})
		state.SnapshotConfiguration.ConfigServers[0].Address = "mutated"
		entries[0].Data[0] = 'X'
		assertAtomicState(t, store, want, wantEntries)
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(state.SnapshotConfiguration); err != nil {
		t.Fatal(err)
	}
	invalid := []contract.LogEntry{{Index: 0, Term: 1, Type: contract.LogConfiguration, Data: buf.Bytes()}}
	ms := NewMapStorage()
	ms.mu.Lock()
	err := ms.storeStateLocked(contract.StateWrite{State: want, Mode: contract.ReplaceLog, Entries: invalid})
	ms.mu.Unlock()
	if err == nil {
		t.Fatal("mismatched retained configuration accepted")
	}
}

func TestAtomicConcurrentReaders(t *testing.T) {
	for _, provider := range []string{"memory", "file"} {
		t.Run(provider, func(t *testing.T) {
			var store contract.AtomicStorage = NewMapStorage()
			if provider == "file" {
				store = NewFileStorage(t.TempDir())
			}
			state := initialAtomicState()
			state.CurrentTerm = 0
			store.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog, Entries: []contract.LogEntry{{Index: 0, Term: 0, Type: contract.LogCommand}}})
			var readers sync.WaitGroup
			for range 4 {
				readers.Go(func() {
					for range 40 {
						s, entries, err := store.LoadState()
						if err != nil {
							t.Error(err)
							return
						}
						if s.CurrentTerm != len(entries)-1 || entries[len(entries)-1].Term != s.CurrentTerm {
							t.Errorf("mixed state: term %d, entries %v", s.CurrentTerm, entries)
							return
						}
						store.Get("currentTerm")
						store.HasData()
					}
				})
			}
			for i := 1; i <= 30; i++ {
				state.CurrentTerm = i
				store.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceSuffix, FromIndex: i, Entries: []contract.LogEntry{{Index: i, Term: i, Type: contract.LogCommand}}})
			}
			readers.Wait()
		})
	}
}

func TestAtomicRecoveredUnsyncedPacketStabilized(t *testing.T) {
	const dir = "/data"
	path := filepath.Join(dir, _logFileName)
	old := initialAtomicState()
	next := old
	next.CurrentTerm = 2
	next.VotedFor = 3
	packet, err := encodeAtomicPacket(atomicState, next, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("syncFailure%t", fail), func(t *testing.T) {
			m := newJournalMedium()
			m.seedLog(dir, atomicBaseFile(t, old, nil))
			// После сбоя процесса весь пакет остаётся в кэше ОС, но не на носителе.
			m.staging[path] = append(bytes.Clone(m.files[path]), packet...)
			read := m.readSeam()
			read.openRegular = func(_, name string) (readFile, int64, error) {
				raw := m.staging[filepath.Join(dir, name)]
				return &probeReadFile{data: raw}, int64(len(raw)), nil
			}
			write := m.writeSeam()
			write.openLog = func(_, name string) (writeAtFile, int64, error) {
				if err := m.step("openLog"); err != nil {
					return nil, 0, err
				}
				full := filepath.Join(dir, name)
				return &journalFile{medium: m, name: full}, int64(len(m.staging[full])), nil
			}
			fs := newFileStorage(dir, write, read)
			if err := fs.loadAll(); err != nil {
				t.Fatal(err)
			}
			if fail {
				m.crashOp = "syncFile"
			}
			got, _, err := fs.LoadState()
			if fail {
				if err == nil {
					t.Fatal("failed startup returned success")
				}
			} else if err != nil || !reflect.DeepEqual(got, next) {
				t.Fatalf("startup = %+v, %v", got, err)
			}
			m.crash()
			m.crashed = false
			m.crashOp = ""
			want := next
			if fail {
				want = old
			}
			assertAtomicState(t, openAtomicMedium(t, m), want, nil)
		})
	}
}

func TestAtomicAbsentConfigurationCanonical(t *testing.T) {
	state := initialAtomicState()
	state.SnapshotConfiguration.ConfigServers = []contract.ConfigServer{}
	want := initialAtomicState()
	for _, store := range []contract.AtomicStorage{NewMapStorage(), NewFileStorage(t.TempDir())} {
		store.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog})
		assertAtomicState(t, store, want, nil)
	}
}

func TestAtomicConflictAfterStateTailRecovery(t *testing.T) {
	old := initialAtomicState()
	entries := []contract.LogEntry{{Index: 0, Term: 1, Type: contract.LogCommand, Data: []byte("committed")}, {Index: 1, Term: 1, Type: contract.LogCommand, Data: []byte("uncommitted")}}
	current := old
	current.CurrentTerm = 3
	current.VotedFor = 5
	statePacket, err := encodeAtomicPacket(atomicState, current, nil)
	if err != nil {
		t.Fatal(err)
	}
	raw := append(atomicBaseFile(t, old, entries), statePacket...)
	raw = append(raw, []byte("RLB4")...)
	m := newJournalMedium()
	m.seedLog("/data", raw)
	fs := openAtomicMedium(t, m)
	assertAtomicState(t, fs, current, entries)
	replacement := contract.LogEntry{Index: 1, Term: 3, Type: contract.LogCommand, Data: []byte("replacement")}
	fs.StoreState(contract.StateWrite{State: current, Mode: contract.ReplaceSuffix, FromIndex: 1, Entries: []contract.LogEntry{replacement}})
	entries[1] = replacement
	m.crash()
	m.crashed = false
	assertAtomicState(t, openAtomicMedium(t, m), current, entries)
}

func TestAtomicParentSyncFailure(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(fmt.Sprintf("existing%t", existing), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "node")
			fs := NewFileStorage(dir)
			state := initialAtomicState()
			if existing {
				fs.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog})
				fs = NewFileStorage(dir)
			}
			failure := errors.New("injected parent sync failure")
			fs.write.syncDir = func(string) error { return failure }
			if existing {
				if _, _, err := fs.LoadState(); !errors.Is(err, failure) {
					t.Fatalf("LoadState = %v", err)
				}
			} else {
				fs.mu.Lock()
				_, err := fs.storeStateLocked(contract.StateWrite{State: state, Mode: contract.ReplaceLog})
				fs.mu.Unlock()
				if !errors.Is(err, failure) || fs.atomic {
					t.Fatalf("StoreState = %v, atomic = %t", err, fs.atomic)
				}
				if _, err := os.Stat(filepath.Join(dir, _logFileName)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("log appeared before parent stabilization: %v", err)
				}
			}
		})
	}
}
