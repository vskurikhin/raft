package raft

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

func seedSnapshotSet(t testing.TB, backend AtomicStorage, snaps SnapshotStore, index int, data []byte, configurations ...Configuration) *SnapshotMeta {
	t.Helper()
	if err := snaps.(contract.ManagedSnapshotStore).EnableManagedRetention(); err != nil {
		t.Fatal(err)
	}
	cfg := restoreMeta().Configuration
	if len(configurations) > 0 {
		cfg = configurations[0]
	}
	sink, err := snaps.Create(index, 2, 0, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	meta, r, err := snaps.Open(sink.ID())
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	backend.StoreState(StateWrite{Mode: ReplaceLog, State: PersistentState{CurrentTerm: 2, VotedFor: -1,
		LastSnapshotIndex: index, LastSnapshotTerm: 2, SnapshotID: meta.ID, SnapshotConfigIndex: 0, SnapshotConfiguration: cfg}})
	return meta
}

func newSnapshotSetCM(t *testing.T, atomic bool) *ConsensusModule {
	t.Helper()
	cm, snaps := newInstallSnapshotCM()
	if atomic {
		backend := cm.storage.(AtomicStorage)
		meta := seedSnapshotSet(t, backend, snaps, 10, installSnapshotRequestData(t, map[string]string{"old": "value"}))
		cm.atomicStorage = backend
		cm.managedSnapshots = snaps
		cm.cmState.snapshotMeta = meta
	}
	return cm
}

func startSnapshotSetFSM(t *testing.T, cm *ConsensusModule) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); cm.runFSM() }()
	t.Cleanup(func() { close(cm.shutdownCh); <-done })
}

type snapshotStateOverride struct {
	AtomicStorage
	edit func(*PersistentState, *[]LogEntry)
}

func (s *snapshotStateOverride) LoadState() (PersistentState, []LogEntry, error) {
	state, entries, err := s.AtomicStorage.LoadState()
	if err == nil {
		s.edit(&state, &entries)
	}
	return state, entries, err
}

func TestSnapshotSetStartupExactReference(t *testing.T) {
	for _, provider := range []string{"map", "file"} {
		for _, mode := range []string{"active", "missing", "corrupt", "config", "boundary", "gap", "prefix-config"} {
			t.Run(provider+"/"+mode, func(t *testing.T) {
				dir := t.TempDir()
				var backend AtomicStorage = store.NewMapStorage()
				var snaps SnapshotStore = store.NewInmemSnapshot()
				if provider == "file" {
					backend = store.NewFileStorage(dir)
					var err error
					snaps, err = store.NewFileSnapshot(dir, 2)
					if err != nil {
						t.Fatal(err)
					}
				}
				data := installSnapshotRequestData(t, map[string]string{"active": "yes"})
				active := seedSnapshotSet(t, backend, snaps, 10, data)
				// Опубликованный, но не выбранный WAL объект может остаться после сбоя.
				orphan, err := snaps.Create(20, 2, 0, active.Configuration)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := orphan.Write(installSnapshotRequestData(t, map[string]string{"orphan": "no"})); err != nil {
					t.Fatal(err)
				}
				if err := orphan.Close(); err != nil {
					t.Fatal(err)
				}
				seen := 0
				fsm := &restoreProbeFSM{restore: func(r io.ReadCloser) error {
					seen++
					got, err := io.ReadAll(r)
					if err != nil {
						return err
					}
					if !bytes.Equal(got, data) {
						t.Error("restored inactive snapshot")
					}
					return nil
				}}
				wrapped := &snapshotStateOverride{AtomicStorage: backend, edit: func(state *PersistentState, entries *[]LogEntry) {
					// Защитная проверка стороннего поставщика: штатный StoreState отвергает несогласованный пакет.
					switch mode {
					case "missing":
						state.SnapshotID = "missing"
					case "config":
						state.SnapshotConfigIndex = 1
					case "boundary":
						*entries = []LogEntry{{Index: 10, Term: 1, Type: LogNoop}}
					case "gap":
						*entries = []LogEntry{{Index: 12, Term: 2, Type: LogNoop}}
					case "prefix-config":
						cfg := Configuration{ConfigServers: []ConfigServer{{ID: 9, Address: "9", Suffrage: Voter}}}
						data, err := EncodeConfiguration(cfg)
						if err != nil {
							t.Fatal(err)
						}
						*entries = []LogEntry{{Index: 0, Term: 1, Type: LogConfiguration, Data: data}}
					}
				}}
				if mode == "corrupt" {
					if provider == "file" {
						path := filepath.Join(dir, "snapshots", active.ID, "state.bin")
						if err := os.WriteFile(path, []byte("corrupt"), 0600); err != nil {
							t.Fatal(err)
						}
					} else {
						wrapped.edit = func(state *PersistentState, _ *[]LogEntry) { state.LastSnapshotTerm = 1 }
					}
				}
				cm := newAtomicStorageCM(wrapped)
				cm.fsm = fsm
				cm.snapshotStore = snaps
				err = cm.initStorage(true)
				if mode == "active" {
					if err != nil || seen != 1 || cm.cmState.lastSnapshotIndex != 10 || cm.cmState.fsmAppliedIndex != 10 {
						t.Fatalf("restore=%d state=%+v error=%v", seen, cm.cmState.snapshotMeta, err)
					}
					cm.cmState.state = Leader
					meta, r, err := cm.openSnapshotForSend(2)
					if err != nil {
						t.Fatal(err)
					}
					if meta.ID != active.ID {
						t.Fatal("leader selected inactive snapshot")
					}
					if err := r.Close(); err != nil {
						t.Fatal(err)
					}
				} else if err == nil || seen != 0 {
					t.Fatalf("invalid basis reached Restore: calls=%d err=%v", seen, err)
				}
			})
		}
	}
}

type setSink struct {
	SnapshotSink
	afterCancel                   func()
	writes, closes, cancels       int
	writeErr, closeErr, cancelErr error
	beforeClose                   func()
}

func (s *setSink) Write(p []byte) (int, error) {
	s.writes++
	if s.writeErr != nil {
		return 0, s.writeErr
	}
	return s.SnapshotSink.Write(p)
}
func (s *setSink) Close() error {
	s.closes++
	if s.beforeClose != nil {
		s.beforeClose()
	}
	if s.closeErr != nil {
		return s.closeErr
	}
	return s.SnapshotSink.Close()
}
func (s *setSink) Cancel() error {
	s.cancels++
	if s.afterCancel != nil {
		defer s.afterCancel()
	}
	return errors.Join(s.SnapshotSink.Cancel(), s.cancelErr)
}

func TestSnapshotSetStaging(t *testing.T) {
	for _, mode := range []string{"close", "write-error", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			snaps := store.NewInmemSnapshot()
			if err := snaps.EnableManagedRetention(); err != nil {
				t.Fatal(err)
			}
			sink, err := snaps.Create(10, 2, 0, restoreMeta().Configuration)
			if err != nil {
				t.Fatal(err)
			}
			raw := &setSink{SnapshotSink: sink}
			wrapped := &stagingSnapshotSink{SnapshotSink: raw}
			injected := errors.New("injected write failure")
			if mode == "write-error" {
				raw.writeErr = injected
			}
			_, writeErr := wrapped.Write([]byte("data"))
			if mode == "cancel" {
				if err := wrapped.Cancel(); err != nil {
					t.Fatal(err)
				}
				if err := wrapped.Cancel(); err != nil {
					t.Fatal(err)
				}
			}
			first := wrapped.Close()
			second := wrapped.Close()
			if !errors.Is(first, writeErr) || !errors.Is(second, writeErr) {
				t.Fatalf("close lost first failure: %v %v", first, second)
			}
			if _, err := wrapped.Write([]byte("late")); !errors.Is(err, fs.ErrClosed) {
				t.Fatal("write after close accepted")
			}
			list, err := snaps.List()
			if err != nil {
				t.Fatal(err)
			}
			if len(list) != 0 || raw.closes != 0 || wrapped.ID() != sink.ID() {
				t.Fatal("staging Close published snapshot")
			}
			if mode == "cancel" {
				if wrapped.complete() == nil || raw.cancels != 1 {
					t.Fatal("canceled snapshot can publish")
				}
			} else {
				if mode == "write-error" && !errors.Is(wrapped.complete(), injected) {
					t.Fatal("sticky write error lost")
				}
				if err := raw.Cancel(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

type setStore struct {
	*store.InmemSnapshot
	sink                        *setSink
	createErr, openErr, reapErr error
	afterCreate                 func()
	beforeClose                 func()
	afterClose                  func()
	reaps                       []string
	backend                     AtomicStorage
}

func (s *setStore) Create(i, term, ci int, cfg Configuration) (SnapshotSink, error) {
	if s.createErr != nil {
		return nil, s.createErr
	}
	raw, err := s.InmemSnapshot.Create(i, term, ci, cfg)
	if err != nil {
		return nil, err
	}
	s.sink = &setSink{SnapshotSink: raw, beforeClose: s.beforeClose}
	if s.afterCreate != nil {
		s.afterCreate()
	}
	return s.sink, nil
}
func (s *setStore) Open(id string) (*SnapshotMeta, io.ReadCloser, error) {
	if s.openErr != nil {
		return nil, nil, s.openErr
	}
	if s.afterClose != nil {
		s.afterClose()
	}
	return s.InmemSnapshot.Open(id)
}
func (s *setStore) ReapSnapshots(id string) error {
	if s.backend != nil {
		state, _, err := s.backend.LoadState()
		if err != nil {
			return err
		}
		if state.SnapshotID != id {
			return errors.New("reap preceded WAL")
		}
	}
	s.reaps = append(s.reaps, id)
	if s.reapErr != nil {
		return s.reapErr
	}
	return s.InmemSnapshot.ReapSnapshots(id)
}

func TestSnapshotSetInstallOutcomes(t *testing.T) {
	for _, atomic := range []bool{true, false} {
		for _, mode := range []string{"success", "create", "write", "close", "open", "reap", "term-before-close", "term-before-wal", "covered-before-close"} {
			t.Run(map[bool]string{true: "atomic", false: "legacy"}[atomic]+"/"+mode, func(t *testing.T) {
				cm := newSnapshotSetCM(t, atomic)
				snaps := &setStore{InmemSnapshot: cm.snapshotStore.(*countingSnapshotStore).InmemSnapshot, backend: cm.atomicStorage}
				cm.snapshotStore = snaps
				if atomic {
					cm.managedSnapshots = snaps
				}
				injected := errors.New("injected " + mode)
				if mode == "create" {
					snaps.createErr = injected
				}
				if mode == "open" {
					snaps.openErr = injected
				}
				if mode == "reap" && atomic {
					snaps.reapErr = injected
				}
				snaps.afterCreate = func() {
					if mode == "write" {
						snaps.sink.writeErr = injected
						snaps.sink.cancelErr = errors.New("cleanup failure")
					}
					if mode == "close" {
						snaps.sink.closeErr = injected
					}
					if mode == "term-before-close" {
						cm.mu.Lock()
						cm.cmState.currentTerm = 3
						cm.cmState.votedFor = -1
						cm.persistToStorageLocked(persistSourceTest)
						cm.mu.Unlock()
					}
					if mode == "covered-before-close" {
						cm.mu.Lock()
						cm.cmState.commitIndex = 12
						cm.cmState.lastApplied = 12
						cm.cmState.log = []LogEntry{{Index: 11, Term: 2, Type: LogNoop}, {Index: 12, Term: 2, Type: LogNoop}}
						cm.rebuildLastLogLocked()
						cm.mu.Unlock()
					}
				}
				snaps.beforeClose = func() {
					if cm.snapshotMu.TryLock() {
						cm.snapshotMu.Unlock()
						t.Error("Close outside snapshot mutex")
					}
				}
				snaps.afterClose = func() {
					if mode == "term-before-wal" {
						cm.mu.Lock()
						cm.cmState.currentTerm = 3
						cm.cmState.votedFor = -1
						cm.persistToStorageLocked(persistSourceTest)
						cm.mu.Unlock()
					}
				}
				startSnapshotSetFSM(t, cm)
				data := installSnapshotRequestData(t, map[string]string{"new": "value"})
				req := installSnapshotRequest(1, 12, 2, data)
				respCh := make(chan RPCResponse, 1)
				body := bytes.NewReader(data)
				cm.handleInstallSnapshot(RPC{Command: req, Reader: body, RespChan: respCh}, req)
				resp := <-respCh
				reply := resp.Reply.(*InstallSnapshotResponse)
				if body.Len() != 0 {
					t.Fatal("valid body not consumed")
				}
				installed := mode == "success" || mode == "reap"
				wantSuccess := installed && !(atomic && mode == "reap") || mode == "covered-before-close"
				if reply.Success != wantSuccess {
					t.Fatalf("reply=%+v err=%v", reply, resp.Error)
				}
				if strings.HasPrefix(mode, "term-") && (reply.Term != 3 || resp.Error != nil) {
					t.Fatalf("term response lost: %+v %v", reply, resp.Error)
				}
				if (mode == "create" || mode == "write" || mode == "close" || mode == "open" || mode == "reap" && atomic) && !errors.Is(resp.Error, injected) {
					t.Fatalf("missing error: %v", resp.Error)
				}
				if mode == "write" && !strings.Contains(resp.Error.Error(), "cleanup failure") {
					t.Fatal("cleanup failure lost")
				}
				if installed {
					if cm.cmState.lastSnapshotIndex != 12 || cm.cmState.fsmAppliedIndex != 12 {
						t.Fatal("snapshot not installed")
					}
				} else if cm.cmState.lastSnapshotIndex != 10 {
					t.Fatal("failed install changed active snapshot")
				}
				if atomic && installed {
					state, _, err := cm.atomicStorage.LoadState()
					if err != nil || state.SnapshotID != cm.cmState.snapshotMeta.ID || len(snaps.reaps) != 1 {
						t.Fatalf("active set: %+v %v reaps=%v", state, err, snaps.reaps)
					}
				}
				if mode == "write" || mode == "close" || mode == "term-before-close" || mode == "covered-before-close" {
					if snaps.sink.cancels != 1 {
						t.Fatalf("Cancel count=%d", snaps.sink.cancels)
					}
				}
				if mode == "reap" && atomic {
					before := cm.cmState.snapshotMeta.ID
					cm.handleInstallSnapshot(RPC{Command: req, Reader: bytes.NewReader(data), RespChan: respCh}, req)
					again := <-respCh
					if again.Error != nil || !again.Reply.(*InstallSnapshotResponse).Success || cm.cmState.snapshotMeta.ID != before {
						t.Fatal("retry did not succeed as no-op")
					}
				}
			})
		}
	}
}

func TestSnapshotSetSuffixAndConfigurations(t *testing.T) {
	for _, atomic := range []bool{true, false} {
		for _, match := range []bool{true, false} {
			t.Run(map[bool]string{true: "atomic", false: "legacy"}[atomic]+"/match="+itoa(boolInt(match)), func(t *testing.T) {
				cm := newSnapshotSetCM(t, atomic)
				startSnapshotSetFSM(t, cm)
				term := 2
				cm.cmState.currentTerm = 3
				cfg := Configuration{ConfigServers: []ConfigServer{{ID: 0, Address: "0", Suffrage: Voter}, {ID: 1, Address: "1", Suffrage: Voter}}}
				cfgData, err := EncodeConfiguration(cfg)
				if err != nil {
					t.Fatal(err)
				}
				cm.cmState.log = []LogEntry{{Index: 11, Term: term, Type: LogNoop}, {Index: 12, Term: term, Type: LogNoop}, {Index: 13, Term: 2, Type: LogConfiguration, Data: cfgData}}
				cm.rebuildLastLogLocked()
				cm.rebuildTermIndexMapLocked()
				data := installSnapshotRequestData(t, map[string]string{"key": "value"})
				req := installSnapshotRequest(1, 12, 2, data)
				req.Term = 3
				if !match {
					req.Term = 3
					req.LastLogTerm = 3
				}
				respCh := make(chan RPCResponse, 1)
				cm.handleInstallSnapshot(RPC{Command: req, Reader: bytes.NewReader(data), RespChan: respCh}, req)
				resp := <-respCh
				if resp.Error != nil || !resp.Reply.(*InstallSnapshotResponse).Success {
					t.Fatalf("install: %+v", resp)
				}
				want := restoreMeta().Configuration
				if match {
					want = cfg
				}
				if !reflect.DeepEqual(cm.cmState.configurations.latest, want) || !reflect.DeepEqual(cm.cmState.configurations.committed, restoreMeta().Configuration) {
					t.Fatalf("configurations: %+v", cm.cmState.configurations)
				}
				if match && len(cm.cmState.log) != 1 || !match && len(cm.cmState.log) != 0 {
					t.Fatalf("suffix: %+v", cm.cmState.log)
				}
			})
		}
	}
}

func TestSnapshotSetOpenSerializesWithPublication(t *testing.T) {
	cm := newSnapshotSetCM(t, true)
	cm.cmState.state = Leader
	cm.cmState.log = []LogEntry{{Index: 11, Term: 2, Type: LogNoop}}
	cm.cmState.commitIndex = 11
	cm.cmState.lastApplied = 11
	cm.cmState.fsmAppliedIndex = 11
	cm.rebuildLastLogLocked()
	cm.markLogRewriteDirtyLocked()
	persistAtomicTest(cm, persistSourceTest)
	base := cm.snapshotStore.(*countingSnapshotStore).InmemSnapshot
	old := cm.cmState.snapshotMeta.ID
	entered, release := make(chan struct{}), make(chan struct{})
	snaps := &setStore{InmemSnapshot: base, backend: cm.atomicStorage, afterClose: func() { close(entered); <-release }}
	cm.snapshotStore = snaps
	cm.managedSnapshots = snaps
	type result struct {
		meta   *SnapshotMeta
		reader io.ReadCloser
		err    error
	}
	opened := make(chan result, 1)
	go func() { meta, r, err := cm.openSnapshotForSend(2); opened <- result{meta, r, err} }()
	waitRestoreSignal(t, entered)
	if cm.snapshotMu.TryLock() {
		cm.snapshotMu.Unlock()
		t.Fatal("Open not protected from publication")
	}
	sink, err := base.Create(11, 2, 0, restoreMeta().Configuration)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write(installSnapshotRequestData(t, map[string]string{"old": "value"})); err != nil {
		t.Fatal(err)
	}
	published := make(chan error, 1)
	go func() {
		published <- cm.publishLocalSnapshot(sink, &reqSnapshotFuture{index: 11, term: 2, configIndex: 0, configuration: restoreMeta().Configuration})
	}()
	select {
	case err := <-published:
		t.Fatalf("publication overtook Open: %v", err)
	default:
	}
	close(release)
	openedResult := <-opened
	if openedResult.err != nil || openedResult.meta.ID != old {
		t.Fatalf("selected snapshot=%+v error=%v", openedResult.meta, openedResult.err)
	}
	if err := <-published; err != nil {
		t.Fatal(err)
	}
	if _, _, err := base.Open(old); err == nil {
		t.Fatal("old base was not reaped")
	}
	data, err := io.ReadAll(openedResult.reader)
	if err != nil || !bytes.Equal(data, installSnapshotRequestData(t, map[string]string{"old": "value"})) {
		t.Fatalf("reader invalidated by Reap: %v", err)
	}
	if err := openedResult.reader.Close(); err != nil {
		t.Fatal(err)
	}
}
