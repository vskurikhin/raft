package raft

import (
	"bytes"
	"encoding/gob"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

type publishingFSM struct {
	FSM
	persist  func(SnapshotSink) error
	releases atomic.Int32
}

func (f *publishingFSM) Snapshot() (FSMSnapshot, error) { return &publishingSnapshot{fsm: f}, nil }

type publishingSnapshot struct{ fsm *publishingFSM }

func (s *publishingSnapshot) Persist(sink SnapshotSink) error { return s.fsm.persist(sink) }
func (s *publishingSnapshot) Release()                        { s.fsm.releases.Add(1) }

func TestSnapshotSetLocalPublicationLifecycle(t *testing.T) {
	for _, mode := range []string{"success", "persist-error", "close-error", "cancel", "stale", "term-change", "dead", "reap-error"} {
		t.Run(mode, func(t *testing.T) {
			cm := newSnapshotSetCM(t, true)
			cm.fsmSnapshotCh = make(chan *reqSnapshotFuture)
			cm.cmState.log = []LogEntry{{Index: 11, Term: 2, Type: LogNoop}}
			cm.cmState.commitIndex = 11
			cm.cmState.lastApplied = 11
			cm.cmState.fsmAppliedIndex = 11
			cm.rebuildLastLogLocked()
			cm.markLogRewriteDirtyLocked()
			persistAtomicTest(cm, persistSourceTest)
			original := cm.snapshotStore.(*countingSnapshotStore).InmemSnapshot
			snaps := &setStore{InmemSnapshot: original, backend: cm.atomicStorage}
			cm.snapshotStore = snaps
			cm.managedSnapshots = snaps
			fsm := &publishingFSM{FSM: cm.fsm}
			cm.fsm = fsm
			injected := errors.New("injected publication failure")
			if mode == "reap-error" {
				snaps.reapErr = injected
			}
			snaps.beforeClose = func() {
				if cm.snapshotMu.TryLock() {
					cm.snapshotMu.Unlock()
					t.Error("publication outside snapshot mutex")
				}
				state, _, err := cm.atomicStorage.LoadState()
				if err != nil || state.LastSnapshotIndex != 10 {
					t.Error("WAL preceded snapshot publication")
				}
			}
			fsm.persist = func(sink SnapshotSink) error {
				if !cm.snapshotMu.TryLock() {
					t.Error("Persist holds snapshot mutex")
				} else {
					cm.snapshotMu.Unlock()
				}
				if _, err := sink.Write(installSnapshotRequestData(t, map[string]string{"next": "yes"})); err != nil {
					return err
				}
				if err := sink.Close(); err != nil {
					return err
				}
				if err := sink.Close(); err != nil {
					return err
				}
				if _, _, err := snaps.Open(sink.ID()); err == nil {
					t.Error("Persist published through logical Close")
				}
				switch mode {
				case "persist-error":
					return injected
				case "close-error":
					snaps.sink.closeErr = injected
				case "cancel":
					return sink.Cancel()
				case "stale":
					other, err := original.Create(11, 2, 0, restoreMeta().Configuration)
					if err != nil {
						return err
					}
					if _, err := other.Write(installSnapshotRequestData(t, map[string]string{"next": "yes"})); err != nil {
						return err
					}
					if err := cm.publishLocalSnapshot(other, &reqSnapshotFuture{index: 11, term: 2, configIndex: 0, configuration: restoreMeta().Configuration}); err != nil {
						return err
					}
				case "term-change":
					cm.mu.Lock()
					cm.cmState.currentTerm = 3
					cm.cmState.votedFor = -1
					cm.persistToStorageLocked(persistSourceTest)
					cm.mu.Unlock()
				case "dead":
					cm.mu.Lock()
					cm.cmState.state = Dead
					cm.mu.Unlock()
				}
				return nil
			}
			startSnapshotSetFSM(t, cm)
			err := cm.takeSnapshot()
			if fsm.releases.Load() != 1 {
				t.Fatalf("Release count=%d", fsm.releases.Load())
			}
			installed := mode == "success" || mode == "term-change" || mode == "reap-error"
			if installed {
				state, _, loadErr := cm.atomicStorage.LoadState()
				if loadErr != nil || state.LastSnapshotIndex != 11 || state.SnapshotID != snaps.sink.ID() {
					t.Fatalf("published state=%+v error=%v", state, loadErr)
				}
				if mode == "term-change" && state.CurrentTerm != 3 {
					t.Fatal("term rolled back during publication")
				}
			}
			if mode == "success" || mode == "term-change" || mode == "stale" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil {
				t.Fatal("publication failure returned nil")
			}
			if !installed && snaps.sink.cancels != 1 {
				t.Fatalf("Cancel count=%d", snaps.sink.cancels)
			}
			if mode == "stale" || mode == "dead" || mode == "cancel" || mode == "persist-error" {
				if snaps.sink.closes != 0 {
					t.Fatal("rejected snapshot was published")
				}
			}
		})
	}
}

type retrySnapshotFSM struct {
	FSM
	calls            atomic.Int32
	entered, release chan struct{}
}

func (f *retrySnapshotFSM) Restore(r io.ReadCloser) error {
	call := f.calls.Add(1)
	if call == 2 && f.entered != nil {
		close(f.entered)
		<-f.release
	}
	return f.FSM.Restore(r)
}

func TestSnapshotTCPRetryBoundaries(t *testing.T) {
	for _, afterWAL := range []bool{false, true} {
		t.Run(map[bool]string{false: "body", true: "after-wal"}[afterWAL], func(t *testing.T) {
			t.Cleanup(leaktest.CheckTimeout(t, 2*time.Second))
			client, server, cleanup := newTCPTransportPair(t)
			t.Cleanup(cleanup)
			backend := store.NewMapStorage()
			base := store.NewInmemSnapshot()
			seedSnapshotSet(t, backend, base, 10, installSnapshotRequestData(t, map[string]string{}))
			snaps := &setStore{InmemSnapshot: base, backend: backend}
			canceled := make(chan struct{})
			snaps.afterCreate = func() { snaps.sink.afterCancel = func() { close(canceled) } }
			fsm := &retrySnapshotFSM{FSM: newSnapshotTestFSM()}
			if afterWAL {
				fsm.entered = make(chan struct{})
				fsm.release = make(chan struct{})
			}
			ready := make(chan any)
			cm := newAtomicTestCM(t, 1, []int{0}, server, backend, fsm, ready, snaps)
			t.Cleanup(func() { close(ready); cm.Stop() })
			data := installSnapshotRequestData(t, map[string]string{"new": strings.Repeat("a", 8<<20)})
			req := installSnapshotRequest(0, 12, 2, data)
			conn, err := net.Dial("tcp", string(server.LocalAddr()))
			if err != nil {
				t.Fatal(err)
			}
			if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			// Тип 2 — существующий конверт InstallSnapshot; payload идентичен штатному отправителю.
			if err := gob.NewEncoder(conn).Encode(struct {
				Type byte
				Args any
			}{2, *req}); err != nil {
				t.Fatal(err)
			}
			if afterWAL {
				if _, err := conn.Write(data); err != nil {
					t.Fatal(err)
				}
				waitRestoreSignal(t, fsm.entered)
				state, _, err := backend.LoadState()
				if err != nil || state.LastSnapshotIndex != 12 {
					t.Fatal("Restore preceded WAL")
				}
			} else {
				if _, err := conn.Write(data[:1024]); err != nil {
					t.Fatal(err)
				}
				if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
					t.Fatal(err)
				}
			}
			if err := conn.Close(); err != nil {
				t.Fatal(err)
			}
			var reply InstallSnapshotResponse
			if err := gob.NewDecoder(conn).Decode(&reply); err == nil {
				t.Fatal("aborted attempt delivered a reply")
			}
			if afterWAL {
				close(fsm.release)
			} else {
				waitRestoreSignal(t, canceled)
				state, _, err := backend.LoadState()
				if err != nil || state.LastSnapshotIndex != 10 {
					t.Fatal("short body changed WAL")
				}
			}
			// Первая RPC должна завершить владение reader до повторной попытки.
			if afterWAL {
				deadline := time.Now().Add(5 * time.Second)
				for {
					cm.mu.Lock()
					applied := cm.cmState.fsmAppliedIndex
					cm.mu.Unlock()
					if applied == 12 {
						break
					}
					if time.Now().After(deadline) {
						t.Fatal("Restore did not finish")
					}
					time.Sleep(time.Millisecond)
				}
			}
			retry, err := client.InstallSnapshot(1, *req, bytes.NewReader(data))
			if err != nil || !retry.Success {
				t.Fatalf("retry=%+v error=%v", retry, err)
			}
			if fsm.calls.Load() != 2 {
				t.Fatalf("Restore calls=%d; retry repeated an installed snapshot", fsm.calls.Load())
			}
			state, _, err := backend.LoadState()
			if err != nil || state.LastSnapshotIndex != 12 {
				t.Fatal("retry did not preserve active basis")
			}
			ae, err := client.AppendEntries(1, AppendEntriesArgs{RPCHeader: req.RPCHeader, Term: 2, PrevLogIndex: 12, PrevLogTerm: 2, LeaderCommit: 12})
			if err != nil || !ae.Success {
				t.Fatalf("AE after retry: %+v %v", ae, err)
			}
		})
	}
}

func TestSnapshotTCPStopBeforePublication(t *testing.T) {
	for _, phase := range []string{"receive", "drain", "snapshot-mutex"} {
		t.Run(phase, func(t *testing.T) {
			t.Cleanup(leaktest.CheckTimeout(t, 2*time.Second))
			tr := newSnapshotTCPProbe(t)
			backend := store.NewMapStorage()
			base := store.NewInmemSnapshot()
			seedSnapshotSet(t, backend, base, 10, installSnapshotRequestData(t, map[string]string{}))
			snaps := &setStore{InmemSnapshot: base, backend: backend}
			ready := make(chan any)
			cm := newAtomicTestCM(t, 1, []int{0}, tr, backend, newSnapshotTestFSM(), ready, snaps)
			// ready освобождается сразу: срок выборов вынесен за пределы сценария.
			cm.setTimerConfig(TimerConfig{Reelection: time.Hour, Heartbeat: DefaultHeartbeatTimeout, Ticker: DefaultTickerTimeout, ApplyBatch: DefaultApplyBatchInterval})
			close(ready)
			t.Cleanup(cm.Stop)
			data := installSnapshotRequestData(t, map[string]string{"value": strings.Repeat("z", 8<<10)})
			req := installSnapshotRequest(0, 12, 2, data)
			if phase == "drain" {
				req.Term = 1
			}
			if phase == "snapshot-mutex" {
				cm.snapshotMu.Lock()
			}
			conn, err := net.Dial("tcp", string(tr.LocalAddr()))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
				t.Fatal(err)
			}
			if err := gob.NewEncoder(conn).Encode(struct {
				Type byte
				Args any
			}{2, *req}); err != nil {
				t.Fatal(err)
			}
			bodyData := data
			if phase != "snapshot-mutex" {
				bodyData = data[:512]
			}
			if _, err := conn.Write(bodyData); err != nil {
				t.Fatal(err)
			}
			var probe *snapshotTCPBodyProbe
			select {
			case probe = <-tr.bodies:
			case <-time.After(5 * time.Second):
				t.Fatal("snapshot not dispatched")
			}
			if phase == "snapshot-mutex" {
				waitRestoreSignal(t, probe.full)
			} else {
				waitRestoreSignal(t, probe.second)
			}
			stopped := make(chan struct{})
			go func() { cm.Stop(); tr.Close(); close(stopped) }()
			waitRestoreSignal(t, cm.shutdownCh)
			if phase == "snapshot-mutex" {
				cm.snapshotMu.Unlock()
			}
			waitRestoreSignal(t, stopped)
			var message string
			decoder := gob.NewDecoder(conn)
			err = decoder.Decode(&message)
			if err == nil {
				var reply InstallSnapshotResponse
				if err := decoder.Decode(&reply); err == nil && message == "" && reply.Success {
					t.Fatal("shutdown delivered Success")
				}
			}
			state, _, err := backend.LoadState()
			if err != nil || state.LastSnapshotIndex != 10 {
				t.Fatal("shutdown selected incomplete basis")
			}
			if phase != "drain" && (snaps.sink == nil || snaps.sink.cancels != 1 || snaps.sink.closes != 0) {
				t.Fatal("shutdown did not cancel temporary sink exactly once")
			}
		})
	}
}
