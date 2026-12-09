package raft

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft/pkg/raft/contract"
	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

type restoreCountingReader struct {
	io.Reader
	closes atomic.Int32
	err    error
}

func (r *restoreCountingReader) Close() error { r.closes.Add(1); return r.err }

type restoreProbeFSM struct {
	apply   func(*LogEntry) any
	restore func(io.ReadCloser) error
}

func (f *restoreProbeFSM) Apply(e *LogEntry) any {
	if f.apply != nil {
		return f.apply(e)
	}
	return nil
}
func (f *restoreProbeFSM) Restore(r io.ReadCloser) error { return f.restore(r) }
func (*restoreProbeFSM) Snapshot() (FSMSnapshot, error)  { return &testSnapshot{}, nil }

func TestRestoreReaderOwnership(t *testing.T) {
	restoreErr, closeErr := errors.New("restore injection"), errors.New("close injection")
	for _, closes := range []int{0, 1, 2} {
		for _, fail := range []bool{false, true} {
			t.Run(strconv.Itoa(closes)+"/error="+strconv.FormatBool(fail), func(t *testing.T) {
				raw := &restoreCountingReader{Reader: strings.NewReader("state")}
				if fail {
					raw.err = closeErr
				}
				reader := &restoreReader{reader: raw}
				fsm := &restoreProbeFSM{restore: func(r io.ReadCloser) error {
					for range closes {
						_ = r.Close()
					}
					if fail {
						return restoreErr
					}
					return nil
				}}
				err := restoreFSM(fsm, reader)
				if fail && (!errors.Is(err, restoreErr) || !errors.Is(err, closeErr)) {
					t.Fatalf("lost joined errors: %v", err)
				}
				if !fail && err != nil {
					t.Fatal(err)
				}
				if raw.closes.Load() != 1 {
					t.Fatalf("close count=%d", raw.closes.Load())
				}
				if !errors.Is(reader.Close(), raw.err) {
					t.Fatal("first close result was not preserved")
				}
				if _, err := reader.Read(make([]byte, 1)); !errors.Is(err, fs.ErrClosed) {
					t.Fatalf("Read after Close: %v", err)
				}
			})
		}
	}
}

func restoreMeta() *SnapshotMeta {
	return &SnapshotMeta{Version: ProtocolVersion, ID: "snapshot-12", Index: 12, Term: 2, ConfigIndex: 0,
		Configuration: Configuration{ConfigServers: []ConfigServer{{ID: 0, Address: "0", Suffrage: Voter}}}}
}
func waitRestoreSignal(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for FSM event")
	}
}
func restoreTestFuture(cm *ConsensusModule, index int) *logFuture {
	f := &logFuture{log: LogEntry{Index: index, Term: 2, Type: LogCommand}}
	f.init(cm.shutdownCh)
	return f
}
func awaitRestoreResult(t *testing.T, ch <-chan fsmRestoreResult) fsmRestoreResult {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("restore result timed out")
		return fsmRestoreResult{}
	}
}
func awaitRestoreFuture(t *testing.T, f *logFuture, want error) {
	t.Helper()
	select {
	case err := <-f.ErrorCh():
		if !errors.Is(err, want) {
			t.Fatalf("future error=%v, want %v", err, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("future did not complete")
	}
}

type restoreBatchProbe struct{ *restoreProbeFSM }

func (f *restoreBatchProbe) ApplyBatch(entries []*LogEntry) []any {
	results := make([]any, len(entries))
	for i, e := range entries {
		results[i] = f.Apply(e)
	}
	return results
}
func TestRestoreBarrierOrdersCallbacksAndFiltersQueuedPrefix(t *testing.T) {
	for _, batching := range []bool{false, true} {
		for _, atomic := range []bool{false, true} {
			t.Run("atomic="+strconv.FormatBool(atomic)+"/batch="+strconv.FormatBool(batching), func(t *testing.T) { checkRestoreBarrier(t, batching, atomic) })
		}
	}
}

func checkRestoreBarrier(t *testing.T, batching, atomicProfile bool) {
	t.Helper()
	defer leaktest.CheckTimeout(t, LeaktestBudget)()
	cm := newSnapshotSetCM(t, atomicProfile)
	applyEntered, applyRelease := make(chan struct{}), make(chan struct{})
	restoreEntered, restoreRelease := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	var value atomic.Int32
	cm.cmState.commitIndex = 12
	cm.cmState.lastApplied = 12
	cm.cmState.log = []LogEntry{{Index: 11, Term: 2, Type: LogCommand}, {Index: 12, Term: 2, Type: LogCommand}}
	cm.cmState.lastLogIndex = 12
	cm.fsm = &restoreProbeFSM{apply: func(e *LogEntry) any {
		calls.Add(1)
		if e.Index == 11 {
			close(applyEntered)
			<-applyRelease
		}
		return value.Add(1)
	}, restore: func(r io.ReadCloser) error { close(restoreEntered); <-restoreRelease; value.Store(13); return nil }}
	if batching {
		cm.fsm = &restoreBatchProbe{restoreProbeFSM: cm.fsm.(*restoreProbeFSM)}
	}
	cm.goSpawn(cm.runFSM)
	defer cm.Stop()
	defer func() {
		select {
		case <-applyRelease:
		default:
			close(applyRelease)
		}
		select {
		case <-restoreRelease:
		default:
			close(restoreRelease)
		}
	}()
	first := restoreTestFuture(cm, 11)
	cm.fsmMutateCh <- []*commitTuple{{log: &first.log, future: first}}
	waitRestoreSignal(t, applyEntered)
	result := make(chan fsmRestoreResult, 1)
	raw := &restoreCountingReader{Reader: strings.NewReader("snapshot")}
	meta := restoreMeta()
	meta.Index = 13
	go func() { result <- cm.requestFsmRestore(meta, raw, 2) }()
	select {
	case <-restoreEntered:
		t.Fatal("Restore overlapped Apply")
	default:
	}
	close(applyRelease)
	waitRestoreSignal(t, restoreEntered)
	// Батч уже собран диспетчером до установки, но поступает после передачи reader.
	old := restoreTestFuture(cm, 12)
	cm.fsmMutateCh <- []*commitTuple{{log: &old.log, future: old}}
	cm.mu.Lock()
	applied := cm.cmState.fsmAppliedIndex
	cm.mu.Unlock()
	if applied != 11 {
		t.Fatalf("watermark before Restore completion=%d", applied)
	}
	close(restoreRelease)
	if got := awaitRestoreResult(t, result); got.err != nil || !got.success {
		t.Fatalf("restore result=%+v", got)
	}
	awaitRestoreFuture(t, first, nil)
	awaitRestoreFuture(t, old, ErrLeadershipLost)
	// После установки новый лидер фиксирует следующую команду.
	cm.mu.Lock()
	cm.cmState.commitIndex = 14
	cm.cmState.lastApplied = 14
	cm.cmState.lastLogIndex = 14
	cm.cmState.log = []LogEntry{{Index: 14, Term: 2, Type: LogCommand}}
	cm.mu.Unlock()
	next := restoreTestFuture(cm, 14)
	cm.fsmMutateCh <- []*commitTuple{{log: &next.log, future: next}}
	awaitRestoreFuture(t, next, nil)
	if calls.Load() != 2 || value.Load() != 14 || old.response != nil {
		t.Fatalf("calls=%d value=%d covered response=%v", calls.Load(), value.Load(), old.response)
	}
	if raw.closes.Load() != 1 {
		t.Fatal("reader was not closed exactly once")
	}
}

func TestRestoreStopOwnership(t *testing.T) {
	for _, atomicProfile := range []bool{false, true} {
		for _, handedOff := range []bool{false, true} {
			t.Run("atomic="+strconv.FormatBool(atomicProfile)+"/handoff="+strconv.FormatBool(handedOff), func(t *testing.T) {
				defer leaktest.CheckTimeout(t, LeaktestBudget)()
				cm := newSnapshotSetCM(t, atomicProfile)
				entered, release := make(chan struct{}), make(chan struct{})
				raw := &restoreCountingReader{Reader: strings.NewReader("snapshot")}
				cm.fsm = &restoreProbeFSM{restore: func(r io.ReadCloser) error { close(entered); <-release; return r.Close() }}
				if handedOff {
					cm.goSpawn(cm.runFSM)
				}
				result := make(chan fsmRestoreResult, 1)
				go func() { result <- cm.requestFsmRestore(restoreMeta(), raw, 2) }()
				if handedOff {
					waitRestoreSignal(t, entered)
				}
				stopped := make(chan struct{})
				go func() { cm.Stop(); close(stopped) }()
				got := awaitRestoreResult(t, result)
				if !errors.Is(got.err, contract.ErrRaftShutdown) {
					t.Fatalf("shutdown result=%+v", got)
				}
				if handedOff {
					if raw.closes.Load() != 0 {
						t.Fatal("sender closed the reader owned by Restore")
					}
					select {
					case <-stopped:
						t.Fatal("Stop returned before Restore completed")
					default:
					}
					close(release)
				}
				waitRestoreSignal(t, stopped)
				if raw.closes.Load() != 1 {
					t.Fatalf("close count=%d", raw.closes.Load())
				}
			})
		}
	}
}

func TestRestoreBasisBeforeCallback(t *testing.T) {
	for _, profile := range []string{"legacy", "atomic-helper"} {
		for _, matching := range []bool{false, true} {
			t.Run(profile+"/matching="+strconv.FormatBool(matching), func(t *testing.T) {
				cm, _ := newInstallSnapshotCM()
				backend := store.NewMapStorage()
				cm.storage = backend
				if profile == "atomic-helper" {
					cm.atomicStorage = backend
				}
				cfg := Configuration{ConfigServers: []ConfigServer{{ID: 0, Address: "0", Suffrage: Voter}, {ID: 1, Address: "1", Suffrage: Voter}}}
				data, err := EncodeConfiguration(cfg)
				if err != nil {
					t.Fatal(err)
				}
				boundaryTerm := 1
				if matching {
					boundaryTerm = 2
				}
				// При несовпадении терма незакреплённый хвост относится к прежнему лидеру.
				cm.cmState.lastSnapshotTerm = 1
				cm.cmState.log = []LogEntry{{Index: 11, Term: boundaryTerm}, {Index: 12, Term: boundaryTerm}, {Index: 13, Term: 2, Type: LogConfiguration, Data: data}}
				cm.cmState.lastLogIndex = 13
				cm.cmState.lastLogTerm = 2
				cm.fsm = &restoreProbeFSM{restore: func(r io.ReadCloser) error {
					if cm.cmState.fsmAppliedIndex != 10 {
						t.Fatal("FSM watermark published before Restore")
					}
					var logs []LogEntry
					if profile == "atomic-helper" {
						state, entries, err := backend.LoadState()
						if err != nil {
							t.Fatal(err)
						}
						logs = entries
						if state.SnapshotID != "snapshot-12" || state.LastSnapshotIndex != 12 || state.CurrentTerm != 2 || state.SnapshotConfigIndex != 0 {
							t.Fatalf("persistent state=%+v", state)
						}
					} else {
						logs, err = backend.LoadLog()
						if err != nil {
							t.Fatal(err)
						}
						raw, _ := backend.Get("lastSnapshotIndex")
						var index int
						gobDecode(t, raw, &index)
						if index != 12 {
							t.Fatal("basis not saved")
						}
					}
					want := 0
					if matching {
						want = 1
					}
					if len(logs) != want {
						t.Fatalf("retained entries=%v", logs)
					}
					return nil
				}}
				req := &fsmRestoreRequest{meta: *restoreMeta(), term: 2, reader: &restoreReader{reader: io.NopCloser(bytes.NewReader(nil))}, result: make(chan fsmRestoreResult, 1)}
				if !cm.handleFsmRestore(req) {
					t.Fatal("Restore was rejected")
				}
				if got := awaitRestoreResult(t, req.result); !got.success || got.err != nil {
					t.Fatalf("result=%+v", got)
				}
				if cm.cmState.configurations.committedIndex != 0 {
					t.Fatal("suffix configuration was treated as committed")
				}
				wantLatest := 0
				if matching {
					wantLatest = 13
				}
				if cm.cmState.configurations.latestIndex != wantLatest {
					t.Fatalf("latest index=%d", cm.cmState.configurations.latestIndex)
				}
			})
		}
	}
}

func TestRestorePreflightAndTermChange(t *testing.T) {
	for _, mode := range []string{"covered", "covered-conflict", "term-before", "term-during", "close-before"} {
		t.Run(mode, func(t *testing.T) {
			cm, _ := newInstallSnapshotCM()
			raw := &restoreCountingReader{Reader: strings.NewReader("snapshot")}
			called := false
			cm.fsm = &restoreProbeFSM{restore: func(r io.ReadCloser) error {
				called = true
				if mode == "term-during" {
					cm.mu.Lock()
					cm.cmState.currentTerm = 3
					cm.cmState.votedFor = -1
					cm.persistToStorageLocked(persistSourceTest)
					cm.mu.Unlock()
				}
				return nil
			}}
			meta := restoreMeta()
			switch mode {
			case "covered", "covered-conflict":
				meta.Index = 10
				if mode == "covered-conflict" {
					meta.Term = 1
				}
			case "term-before", "close-before":
				cm.cmState.currentTerm = 3
				if mode == "close-before" {
					raw.err = errors.New("preflight close injection")
				}
			}
			req := &fsmRestoreRequest{meta: *meta, term: 2, reader: &restoreReader{reader: raw}, result: make(chan fsmRestoreResult, 1)}
			restored := cm.handleFsmRestore(req)
			got := awaitRestoreResult(t, req.result)
			if restored != (mode == "term-during") || called != restored || got.success != (mode == "covered") || raw.closes.Load() != 1 {
				t.Fatalf("restored=%v called=%v result=%+v closes=%d", restored, called, got, raw.closes.Load())
			}
			if !restored && cm.storage.HasData() {
				t.Fatal("rejected or covered snapshot changed storage")
			}
			if mode == "close-before" && !errors.Is(got.err, raw.err) {
				t.Fatalf("close failure lost: %v", got.err)
			}
			if strings.HasPrefix(mode, "term") && got.term != 3 {
				t.Fatalf("reply term=%d", got.term)
			}
		})
	}
}

func TestRestoreFatalSubprocess(t *testing.T) {
	if mode := os.Getenv("RAFT_RESTORE_FATAL_CASE"); mode != "" {
		closeErr := error(nil)
		if strings.Contains(mode, "close") {
			closeErr = errors.New("injected first close failure")
		}
		fsm := &restoreProbeFSM{restore: func(r io.ReadCloser) error {
			_ = r.Close()
			_ = r.Close()
			if strings.Contains(mode, "restore") {
				return errors.New("injected restore failure")
			}
			return nil
		}}
		raw := &restoreCountingReader{Reader: strings.NewReader("state"), err: closeErr}
		if strings.HasPrefix(mode, "startup") {
			cm, _ := newInstallSnapshotCM()
			snaps := &restoreInjectedStore{SnapshotStore: cm.snapshotStore, reader: raw, meta: restoreMeta()}
			cm.markLogRewriteDirtyLocked()
			persistAtomicTest(cm, persistSourceTest)
			NewConsensusModule(0, nil, transp.NewInmemTransport("fatal-child"), cm.storage, fsm, make(chan any), snaps)
		} else {
			cm, _ := newInstallSnapshotCM()
			cm.fsm = fsm
			cm.handleFsmRestore(&fsmRestoreRequest{meta: *restoreMeta(), term: 2, reader: &restoreReader{reader: raw}, result: make(chan fsmRestoreResult, 1)})
		}
		t.Fatal("Restore error returned without terminating the process")
	}
	for _, phase := range []string{"startup", "install"} {
		for _, failure := range []string{"restore", "close", "restore-close"} {
			t.Run(phase+"/"+failure, func(t *testing.T) {
				mode := phase + "-" + failure
				cmd := exec.Command(os.Args[0], "-test.run=^TestRestoreFatalSubprocess$")
				cmd.Env = append(os.Environ(), "RAFT_RESTORE_FATAL_CASE="+mode)
				var stdout, stderr bytes.Buffer
				cmd.Stdout = &stdout
				cmd.Stderr = &stderr
				err := cmd.Start()
				if err != nil {
					t.Fatal(err)
				}
				done := make(chan error, 1)
				go func() { done <- cmd.Wait() }()
				select {
				case err = <-done:
				case <-time.After(10 * time.Second):
					killErr := cmd.Process.Kill()
					<-done
					t.Fatalf("child timed out: kill=%v", killErr)
				}
				var exit *exec.ExitError
				if !errors.As(err, &exit) || exit.ExitCode() != 1 {
					t.Fatalf("exit=%v stdout=%s stderr=%s", err, &stdout, &stderr)
				}
				out := stdout.String() + stderr.String()
				for _, part := range []string{"restore", "close"} {
					if strings.Contains(failure, part) && !strings.Contains(out, "injected "+map[string]string{"restore": "restore failure", "close": "first close failure"}[part]) {
						t.Fatalf("missing %s failure: %s", part, out)
					}
				}
				t.Logf("child=%s rc=%d stderr=%s", mode, exit.ExitCode(), stderr.String())
				if dir := os.Getenv("RAFT_RESTORE_ARTIFACT_DIR"); dir != "" {
					for name, data := range map[string][]byte{mode + ".stdout": stdout.Bytes(), mode + ".stderr": stderr.Bytes(), mode + ".rc": []byte("1\n")} {
						if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
							t.Fatal(err)
						}
					}
				}
			})
		}
	}
}

type restoreInjectedStore struct {
	SnapshotStore
	reader io.ReadCloser
	meta   *SnapshotMeta
}

func (s *restoreInjectedStore) List() ([]*SnapshotMeta, error) { return []*SnapshotMeta{s.meta}, nil }
func (s *restoreInjectedStore) Open(string) (*SnapshotMeta, io.ReadCloser, error) {
	return s.meta, s.reader, nil
}
