package raft

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

type cleanupObservedStore struct {
	*store.FileSnapshot
	beforeReap func(string)
	reapErr    error
	reaps      atomic.Int32
}

func (s *cleanupObservedStore) ReapSnapshots(id string) error {
	s.reaps.Add(1)
	if s.beforeReap != nil {
		s.beforeReap(id)
	}
	if s.reapErr != nil {
		return s.reapErr
	}
	return s.FileSnapshot.ReapSnapshots(id)
}

func cleanupFileCM(t *testing.T, retain int) (*ConsensusModule, *store.FileStorage, *store.FileSnapshot, string, []byte) {
	t.Helper()
	dir := t.TempDir()
	backend := store.NewFileStorage(dir)
	files, err := store.NewFileSnapshot(dir, retain)
	if err != nil {
		t.Fatal(err)
	}
	data := installSnapshotRequestData(t, map[string]string{"persisted": "value"})
	cfg := Configuration{ConfigServers: []ConfigServer{{ID: 0, Address: "0", Suffrage: Voter}, {ID: 1, Address: "1", Suffrage: Voter}}}
	meta := seedSnapshotSet(t, backend, files, 10, data, cfg)
	state, _, err := backend.LoadState()
	if err != nil {
		t.Fatal(err)
	}
	var entries []LogEntry
	for i := 11; i <= 14; i++ {
		entries = append(entries, LogEntry{Index: i, Term: 2, Type: LogNoop})
	}
	backend.StoreState(StateWrite{State: state, Mode: ReplaceLog, Entries: entries})
	cm, _ := newInstallSnapshotCM()
	cm.storage, cm.snapshotStore = backend, files
	if err := cm.initStorage(true); err != nil {
		t.Fatal(err)
	}
	if cm.cmState.snapshotMeta.ID != meta.ID || cm.atomicStorage == nil || cm.managedSnapshots == nil {
		t.Fatal("atomic snapshot set not selected")
	}
	return cm, backend, files, dir, data
}

func cleanupSink(t *testing.T, s SnapshotStore, index int, cfg Configuration, data []byte) SnapshotSink {
	t.Helper()
	sink, err := s.Create(index, 2, 0, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write(data); err != nil {
		t.Fatal(err)
	}
	return sink
}

func assertCleanupFileSet(t *testing.T, dir string, want PersistentState, suffix []LogEntry, data []byte) {
	t.Helper()
	backend := store.NewFileStorage(dir)
	state, entries, err := backend.LoadState()
	if err != nil || !reflect.DeepEqual(state, want) || !reflect.DeepEqual(entries, suffix) {
		t.Fatalf("file set mismatch: state=%+v log=%+v error=%v", state, entries, err)
	}
	files, err := store.NewFileSnapshot(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	meta, r, err := files.Open(state.SnapshotID)
	if err != nil {
		t.Fatal(err)
	}
	got, readErr := io.ReadAll(r)
	closeErr := r.Close()
	if readErr != nil || closeErr != nil || !bytes.Equal(got, data) || meta.Index != state.LastSnapshotIndex ||
		meta.Term != state.LastSnapshotTerm || meta.ConfigIndex != state.SnapshotConfigIndex ||
		!reflect.DeepEqual(meta.Configuration, state.SnapshotConfiguration) {
		t.Fatalf("file snapshot mismatch: meta=%+v read=%v close=%v", meta, readErr, closeErr)
	}
	next := meta.Index + 1
	for _, entry := range entries {
		if entry.Index <= meta.Index {
			if entry.Index == meta.Index && entry.Term != meta.Term {
				t.Fatal("retained boundary term mismatch")
			}
			continue
		}
		if entry.Index != next {
			t.Fatalf("file suffix gap at %d after snapshot %d", entry.Index, meta.Index)
		}
		next++
	}
}

func TestSnapshotCleanupAfterWAL(t *testing.T) {
	for _, retain := range []int{1, 2} {
		for _, install := range []bool{false, true} {
			t.Run(fmt.Sprintf("retain=%d/install=%t", retain, install), func(t *testing.T) {
				t.Cleanup(leaktest.CheckTimeout(t, LeaktestBudget))
				cm, backend, files, dir, data := cleanupFileCM(t, retain)
				old, suffix, err := backend.LoadState()
				if err != nil {
					t.Fatal(err)
				}
				// Неактивные объекты могли остаться после остановки между Close и WAL.
				for i := 0; i < 3; i++ {
					sink := cleanupSink(t, files, 12, old.SnapshotConfiguration, data)
					if err := sink.Close(); err != nil {
						t.Fatal(err)
					}
					if err := sink.Cancel(); err != nil {
						t.Fatal(err)
					}
					assertCleanupFileSet(t, dir, old, suffix, data)
				}
				gate := newBoundaryStorage(backend)
				gate.selectWrite = func(w StateWrite) bool { return w.State.LastSnapshotIndex == 12 }
				defer gate.unblock()
				cm.storage, cm.atomicStorage = gate, gate
				observed := &cleanupObservedStore{FileSnapshot: files, beforeReap: func(id string) {
					state, _, loadErr := backend.LoadState()
					if loadErr != nil || state.SnapshotID != id || id == old.SnapshotID {
						t.Error("cleanup preceded the selected WAL")
					}
					if cm.snapshotMu.TryLock() {
						cm.snapshotMu.Unlock()
						t.Error("cleanup escaped snapshot mutex")
					}
				}}
				cm.snapshotStore, cm.managedSnapshots = observed, observed
				if install {
					startSnapshotSetFSM(t, cm)
				} else {
					// Два уже применённых Noop не изменили содержимое машины состояний.
					cm.cmState.commitIndex, cm.cmState.lastApplied, cm.cmState.fsmAppliedIndex = 12, 12, 12
				}
				sink := cleanupSink(t, files, 12, old.SnapshotConfiguration, data)
				done := make(chan error, 1)
				go func() {
					if install {
						req := installSnapshotRequest(1, 12, 2, data)
						result := cm.publishInstalledSnapshot(sink, req, old.SnapshotConfiguration)
						if result.err == nil && !result.success {
							result.err = errors.New("Install failed without an error")
						}
						done <- result.err
					} else {
						done <- cm.publishLocalSnapshot(sink, &reqSnapshotFuture{index: 12, term: 2, configIndex: 0, configuration: old.SnapshotConfiguration})
					}
				}()
				select {
				case <-gate.entered:
				case <-time.After(5 * time.Second):
					t.Fatal("WAL gate not reached")
				}
				assertCleanupFileSet(t, dir, old, suffix, data)
				if observed.reaps.Load() != 0 {
					t.Fatal("cleanup ran before WAL")
				}
				gate.once.Do(func() { close(gate.release) })
				waitRestoreSignal(t, gate.durable)
				if observed.reaps.Load() != 0 {
					t.Fatal("cleanup ran before StoreState returned")
				}
				gate.unblock()
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("publication did not finish")
				}
				state, _, err := backend.LoadState()
				if err != nil || state.SnapshotID != sink.ID() || observed.reaps.Load() != 1 {
					t.Fatalf("selected state=%+v error=%v reaps=%d", state, err, observed.reaps.Load())
				}
				expectedLog := suffix[1:]
				if install {
					expectedLog = suffix[2:]
				}
				assertCleanupFileSet(t, dir, state, expectedLog, data)
				list, err := files.List()
				if err != nil || len(list) != retain {
					t.Fatalf("retained objects=%d error=%v", len(list), err)
				}
				t.Logf("prepared=3 retain=%d install=%t old_R=%s new_R=%s suffix=13..14 reap_after_StoreState=true", retain, install, old.SnapshotID, sink.ID())
			})
		}
	}
}

type cleanupSendTransport struct {
	Transport
	entered chan InstallSnapshotRequest
	release chan struct{}
	data    []byte
	err     error
}

func (s *cleanupSendTransport) InstallSnapshot(_ ServerID, req InstallSnapshotRequest, r io.Reader) (InstallSnapshotResponse, error) {
	s.entered <- req
	<-s.release
	s.data, s.err = io.ReadAll(r)
	return InstallSnapshotResponse{Term: req.Term, Success: s.err == nil}, s.err
}

func TestSnapshotCleanupOutgoingFileReader(t *testing.T) {
	for _, stale := range []bool{false, true} {
		t.Run(fmt.Sprintf("stale=%t", stale), func(t *testing.T) {
			t.Cleanup(leaktest.CheckTimeout(t, LeaktestBudget))
			cm, backend, files, dir, data := cleanupFileCM(t, 1)
			old, _, err := backend.LoadState()
			if err != nil {
				t.Fatal(err)
			}
			orphan := cleanupSink(t, files, 12, old.SnapshotConfiguration, data)
			if err := orphan.Close(); err != nil {
				t.Fatal(err)
			}
			cm.cmState.state = Leader
			cm.cmState.commitIndex, cm.cmState.lastApplied, cm.cmState.fsmAppliedIndex = 12, 12, 12
			cm.leaderState.nextIndex, cm.leaderState.matchIndex = map[int]int{1: 0}, map[int]int{1: -1}
			cm.leaderState.commitmentTracker = newCommitmentTracker(0, 2, 10, make(chan int, 1))
			cm.leaderState.commitmentTracker.setConfiguration([]int{0, 1}, cm.lookupTermLocked)
			tr := &cleanupSendTransport{entered: make(chan InstallSnapshotRequest, 1), release: make(chan struct{})}
			var once sync.Once
			defer once.Do(func() { close(tr.release) })
			cm.transport = tr
			done := make(chan struct{})
			go func() { defer close(done); cm.leaderSendSnapshot(1, 2) }()
			select {
			case req := <-tr.entered:
				if req.LastLogIndex != 10 || req.Term != 2 {
					t.Fatalf("sent a prepared snapshot instead of active: %+v", req)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("snapshot send did not start")
			}
			for _, mu := range []*sync.Mutex{&cm.snapshotMu, &cm.mu} {
				if !mu.TryLock() {
					t.Fatal("outgoing network holds a mutex")
				}
				mu.Unlock()
			}
			sink := cleanupSink(t, files, 12, old.SnapshotConfiguration, data)
			if err := cm.publishLocalSnapshot(sink, &reqSnapshotFuture{index: 12, term: 2, configIndex: 0, configuration: old.SnapshotConfiguration}); err != nil {
				t.Fatal(err)
			}
			list, err := files.List()
			if err != nil || len(list) != 1 || list[0].ID != sink.ID() {
				t.Fatalf("old snapshot not reaped: %+v %v", list, err)
			}
			if stale {
				cm.mu.Lock()
				cm.cmState.state, cm.cmState.currentTerm, cm.cmState.votedFor = Follower, 3, -1
				cm.persistToStorageLocked(persistSourceTest)
				cm.mu.Unlock()
			}
			once.Do(func() { close(tr.release) })
			waitRestoreSignal(t, done)
			if tr.err != nil || !bytes.Equal(tr.data, data) {
				t.Fatalf("open file did not survive Reap: %v", tr.err)
			}
			wantNext, wantMatch := 11, 10
			if stale {
				wantNext, wantMatch = 0, -1
			}
			if cm.leaderState.nextIndex[1] != wantNext || cm.leaderState.matchIndex[1] != wantMatch {
				t.Fatal("snapshot response changed the wrong replication state")
			}
			state, _, err := backend.LoadState()
			if err != nil {
				t.Fatal(err)
			}
			assertCleanupFileSet(t, dir, state, []LogEntry{{Index: 12, Term: 2, Type: LogNoop}, {Index: 13, Term: 2, Type: LogNoop}, {Index: 14, Term: 2, Type: LogNoop}}, data)
			t.Logf("active=%s prepared=%s new=%s old_reader_survived=true stale_reply=%t", old.SnapshotID, orphan.ID(), sink.ID(), stale)
		})
	}
}

func TestSnapshotCleanupErrorDoesNotRollback(t *testing.T) {
	for _, install := range []bool{false, true} {
		t.Run(fmt.Sprintf("install=%t", install), func(t *testing.T) {
			t.Cleanup(leaktest.CheckTimeout(t, LeaktestBudget))
			cm, backend, files, dir, data := cleanupFileCM(t, 1)
			old, suffix, err := backend.LoadState()
			if err != nil {
				t.Fatal(err)
			}
			removal := errors.New("injected removal failure")
			syncFailure := errors.New("injected directory sync failure")
			observed := &cleanupObservedStore{FileSnapshot: files, reapErr: errors.Join(removal, syncFailure)}
			cm.snapshotStore, cm.managedSnapshots = observed, observed
			sink := cleanupSink(t, files, 12, old.SnapshotConfiguration, data)
			var output bytes.Buffer
			writer := log.Writer()
			log.SetOutput(&output)
			defer log.SetOutput(writer)
			if install {
				startSnapshotSetFSM(t, cm)
				result := cm.publishInstalledSnapshot(sink, installSnapshotRequest(1, 12, 2, data), old.SnapshotConfiguration)
				err = result.err
				if result.success {
					t.Fatal("cleanup failure returned Success")
				}
				suffix = suffix[2:]
			} else {
				cm.cmState.commitIndex, cm.cmState.lastApplied, cm.cmState.fsmAppliedIndex = 12, 12, 12
				err = cm.publishLocalSnapshot(sink, &reqSnapshotFuture{index: 12, term: 2, configuration: old.SnapshotConfiguration})
				suffix = suffix[1:]
			}
			if !errors.Is(err, removal) || !errors.Is(err, syncFailure) || observed.reaps.Load() != 1 {
				t.Fatalf("cleanup error not returned: %v", err)
			}
			if !strings.Contains(output.String(), "reap active snapshot "+sink.ID()) ||
				!strings.Contains(output.String(), removal.Error()) || !strings.Contains(output.String(), syncFailure.Error()) {
				t.Fatalf("cleanup error not logged: %s", &output)
			}
			state, _, loadErr := backend.LoadState()
			if loadErr != nil || state.SnapshotID != sink.ID() || cm.cmState.snapshotMeta.ID != sink.ID() {
				t.Fatalf("WAL or CM rolled back: state=%+v error=%v", state, loadErr)
			}
			assertCleanupFileSet(t, dir, state, suffix, data)
			t.Logf("install=%t selected=%s returned=%v log=%s", install, sink.ID(), err, &output)
		})
	}
}
