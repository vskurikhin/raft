package raft

import (
	"bytes"
	"encoding/gob"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

type snapshotTCPBodyProbe struct {
	io.Reader
	entered  chan struct{}
	once     sync.Once
	read     atomic.Int64
	size     int64
	full     chan struct{}
	fullOnce sync.Once
	second   chan struct{}
	calls    atomic.Int32
}

func (r *snapshotTCPBodyProbe) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.entered) })
	if r.calls.Add(1) == 2 {
		close(r.second)
	}
	n, err := r.Reader.Read(p)
	if r.read.Add(int64(n)) == r.size {
		r.fullOnce.Do(func() { close(r.full) })
	}
	return n, err
}

type snapshotSendingReader struct {
	io.Reader
	release <-chan struct{}
	stopped chan struct{}
	sent    int
	once    sync.Once
}

func (r *snapshotSendingReader) Read(p []byte) (int, error) {
	if r.sent >= 64<<10 {
		r.once.Do(func() { close(r.stopped); <-r.release })
	}
	n, err := r.Reader.Read(p)
	r.sent += n
	return n, err
}

type snapshotTCPProbe struct {
	*transp.TCPTransport
	consumer chan RPC
	stop     chan struct{}
	done     chan struct{}
	bodies   chan *snapshotTCPBodyProbe
	pending  chan struct{}
	release  chan struct{}
	stopped  chan struct{}
	calls    atomic.Int32
	ae       atomic.Int32
	response chan RPCResponse
}

func newSnapshotTCPProbe(t *testing.T) *snapshotTCPProbe {
	t.Helper()
	tr, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{InstallSnapshotTimeout: time.Second, GenericRPCTimeout: 2 * time.Second, ResponseTimeout: 2 * time.Second}, 2)
	if err != nil {
		t.Fatal(err)
	}
	p := &snapshotTCPProbe{TCPTransport: tr, consumer: make(chan RPC), stop: make(chan struct{}), done: make(chan struct{}), bodies: make(chan *snapshotTCPBodyProbe, 1), pending: make(chan struct{}, 1), response: make(chan RPCResponse, 4)}
	go func() {
		defer close(p.done)
		for {
			select {
			case rpc := <-tr.Consumer():
				if req, ok := rpc.Command.(*InstallSnapshotRequest); ok {
					r := &snapshotTCPBodyProbe{Reader: rpc.Reader, entered: make(chan struct{}), full: make(chan struct{}), second: make(chan struct{}), size: req.DataSize}
					rpc.Reader = r
					p.bodies <- r
				} else {
					select {
					case p.pending <- struct{}{}:
					default:
					}
				}
				select {
				case p.consumer <- rpc:
				case <-p.stop:
					return
				}
			case <-p.stop:
				return
			}
		}
	}()
	t.Cleanup(func() { close(p.stop); p.Close(); <-p.done })
	return p
}
func (p *snapshotTCPProbe) Consumer() <-chan RPC { return p.consumer }
func (p *snapshotTCPProbe) InstallSnapshot(id ServerID, req InstallSnapshotRequest, r io.Reader) (InstallSnapshotResponse, error) {
	p.calls.Add(1)
	if p.release != nil {
		r = &snapshotSendingReader{Reader: r, release: p.release, stopped: p.stopped}
	}
	reply, err := p.TCPTransport.InstallSnapshot(id, req, r)
	p.response <- RPCResponse{Reply: reply, Error: err}
	return reply, err
}
func (p *snapshotTCPProbe) AppendEntries(id ServerID, req AppendEntriesArgs) (AppendEntriesReply, error) {
	p.ae.Add(1)
	return p.TCPTransport.AppendEntries(id, req)
}

func TestSnapshotTCPRaftRepliesAndConcurrentTake(t *testing.T) {
	for _, atomicProfile := range []bool{true, false} {
		for _, mode := range []string{"term", "noop", "install", "config", "create", "write", "close", "open", "term-before-wal", "term-after-wal", "covered", "term-during-body", "shutdown-body", "reap-error"} {
			if !atomicProfile && mode == "reap-error" {
				continue
			}
			t.Run(map[bool]string{true: "atomic", false: "legacy"}[atomicProfile]+"/"+mode, func(t *testing.T) {
				t.Cleanup(leaktest.CheckTimeout(t, 2*time.Second))
				sourceTransport, targetTransport := newSnapshotTCPProbe(t), newSnapshotTCPProbe(t)
				sourceTransport.Connect(1, string(targetTransport.LocalAddr()))
				sourceTransport.release = make(chan struct{})
				sourceTransport.stopped = make(chan struct{})
				data := installSnapshotRequestData(t, map[string]string{"large": strings.Repeat("x", 8<<20)})
				cfg := Configuration{ConfigServers: []ConfigServer{{ID: 0, Address: "0", Suffrage: Voter}, {ID: 1, Address: "1", Suffrage: Voter}}}
				sourceBackend, sourceSnaps := store.NewMapStorage(), store.NewInmemSnapshot()
				seedSnapshotTCPProfile(t, atomicProfile, sourceBackend, sourceSnaps, 12, data, cfg)
				sourceReady := make(chan any)
				source := newSnapshotTCPProfileCM(t, atomicProfile, 0, sourceTransport, sourceBackend, newSnapshotTestFSM(), sourceReady, sourceSnaps)
				source.setTimerConfig(TimerConfig{Reelection: time.Hour, Heartbeat: DefaultHeartbeatTimeout, Ticker: DefaultTickerTimeout, ApplyBatch: DefaultApplyBatchInterval})
				t.Cleanup(func() { close(sourceReady); source.Stop() })
				source.mu.Lock()
				source.cmState.state = Leader
				source.leaderState.nextIndex = map[int]int{1: 0}
				source.leaderState.matchIndex = map[int]int{1: -1}
				source.leaderState.inflightAE = map[int]*atomic.Bool{1: {}}
				source.leaderState.commitmentTracker = newCommitmentTracker(0, 2, 12, make(chan int, 1))
				source.leaderState.commitmentTracker.setConfiguration([]int{0, 1}, source.lookupTermLocked)
				if mode == "noop" {
					source.cmState.log = []LogEntry{{Index: 13, Term: 2, Type: LogNoop}}
					source.cmState.commitIndex = 13
					source.cmState.lastApplied = 13
					source.cmState.fsmAppliedIndex = 13
					source.rebuildLastLogLocked()
					source.markLogRewriteDirtyLocked()
					source.persistToStorageLocked(persistSourceTest)
				}
				source.mu.Unlock()
				targetBackend := store.NewMapStorage()
				baseSnaps := store.NewInmemSnapshot()
				index := 10
				if mode == "term" || mode == "noop" {
					index = 12
				}
				seedSnapshotTCPProfile(t, atomicProfile, targetBackend, baseSnaps, index, installSnapshotRequestData(t, map[string]string{"old": "value"}), cfg)
				if mode == "term" && atomicProfile {
					state, _, err := targetBackend.LoadState()
					if err != nil {
						t.Fatal(err)
					}
					state.CurrentTerm = 3
					targetBackend.StoreState(StateWrite{Mode: KeepLog, State: state})
				}
				if mode == "term" && !atomicProfile {
					var buf bytes.Buffer
					if err := gob.NewEncoder(&buf).Encode(3); err != nil {
						t.Fatal(err)
					}
					targetBackend.Set("currentTerm", buf.Bytes())
				}
				snaps := &setStore{InmemSnapshot: baseSnaps, backend: targetBackend}
				targetReady := make(chan any)
				var target *ConsensusModule
				baseFSM := newSnapshotTestFSM()
				var restoreCalls atomic.Int32
				fsm := &restoreProbeFSM{apply: baseFSM.Apply, restore: func(r io.ReadCloser) error {
					err := baseFSM.Restore(r)
					if restoreCalls.Add(1) > 1 && mode == "term-after-wal" {
						target.mu.Lock()
						target.cmState.currentTerm = 3
						target.cmState.votedFor = -1
						target.persistToStorageLocked(persistSourceTest)
						target.mu.Unlock()
					}
					return err
				}}
				var targetFSM FSM = baseFSM
				if mode == "term-after-wal" {
					targetFSM = fsm
				}
				target = newSnapshotTCPProfileCM(t, atomicProfile, 1, targetTransport, targetBackend, targetFSM, targetReady, snaps)
				t.Cleanup(func() { close(targetReady); target.Stop() })
				if mode == "create" {
					snaps.createErr = errors.New("create injection")
				}
				if mode == "write" {
					snaps.afterCreate = func() {
						snaps.sink.writeErr = errors.New("write injection")
						snaps.sink.cancelErr = errors.New("cancel injection")
					}
				}

				if mode == "close" {
					snaps.afterCreate = func() { snaps.sink.closeErr = errors.New("close injection") }
				}
				if mode == "open" {
					snaps.afterCreate = func() { snaps.openErr = errors.New("open injection") }
				}
				if mode == "term-before-wal" {
					snaps.afterClose = func() {
						target.mu.Lock()
						target.cmState.currentTerm = 3
						target.cmState.votedFor = -1
						target.persistToStorageLocked(persistSourceTest)
						target.mu.Unlock()
					}
				}
				if mode == "covered" {
					snaps.afterCreate = func() {
						target.mu.Lock()
						target.cmState.log = []LogEntry{{Index: 11, Term: 2, Type: LogNoop}, {Index: 12, Term: 2, Type: LogNoop}}
						target.cmState.commitIndex = 12
						target.rebuildLastLogLocked()
						target.markLogRewriteDirtyLocked()
						target.persistToStorageLocked(persistSourceTest)
						target.mu.Unlock()
						target.processLogs(12)
					}
				}

				// Ошибка конфигурации должна дойти через настоящий транспорт; остальные
				// варианты проверяют настоящий путь обновления состояния лидера.
				finished := make(chan struct{})
				go func() {
					defer close(finished)
					if mode == "config" {
						req := installSnapshotRequest(0, 12, 2, data)
						req.Configuration = []byte("bad")
						_, _ = sourceTransport.InstallSnapshot(1, *req, bytes.NewReader(data))
					} else {
						source.leaderSendSnapshot(1, 2)
					}
				}()
				waitRestoreSignal(t, sourceTransport.stopped)
				var body *snapshotTCPBodyProbe
				select {
				case body = <-targetTransport.bodies:
				case <-time.After(5 * time.Second):
					t.Fatal("receiver did not accept snapshot")
				}
				waitRestoreSignal(t, body.entered)
				select {
				case <-finished:
					t.Fatal("reply arrived before body was released")
				default:
				}
				if mode == "term-during-body" {
					target.mu.Lock()
					target.cmState.currentTerm = 3
					target.cmState.votedFor = -1
					target.persistToStorageLocked(persistSourceTest)
					target.mu.Unlock()
				}
				if mode == "noop" {
					// Фиксация уже доставленного префикса может опережать локальный снимок.
					target.mu.Lock()
					entry := LogEntry{Index: 13, Term: 2, Type: LogNoop}
					target.cmState.log = append(target.cmState.log, entry)
					target.cmState.commitIndex = 13
					target.markLogRewriteDirtyLocked()
					target.rebuildLastLogLocked()
					target.persistToStorageLocked(persistSourceTest)
					target.mu.Unlock()
					target.processLogs(13)
					deadline := time.Now().Add(5 * time.Second)
					for {
						target.mu.Lock()
						applied := target.cmState.fsmAppliedIndex
						target.mu.Unlock()
						if applied == 13 {
							break
						}
						if time.Now().After(deadline) {
							t.Fatal("applied index not published")
						}
						time.Sleep(time.Millisecond)
					}
					take := make(chan error, 1)
					go func() { take <- target.takeSnapshot() }()
					select {
					case err := <-take:
						if err != nil {
							t.Fatal(err)
						}
					case <-time.After(5 * time.Second):
						t.Fatal("network read held snapshot mutex")
					}
					if atomicProfile {
						state, _, err := targetBackend.LoadState()
						if err != nil || state.LastSnapshotIndex != 13 {
							t.Fatalf("take not durable while network paused: %+v %v", state, err)
						}
					} else {
						raw, ok := targetBackend.Get("lastSnapshotIndex")
						if !ok {
							t.Fatal("legacy snapshot index missing")
						}
						var index int
						gobDecode(t, raw, &index)
						if index != 13 {
							t.Fatalf("legacy snapshot index=%d", index)
						}
					}
					aeDone := make(chan error, 1)
					go func() {
						_, err := sourceTransport.TCPTransport.AppendEntries(1, AppendEntriesArgs{RPCHeader: RPCHeader{ProtocolVersion: ProtocolVersion}, Term: 2, PrevLogIndex: 12, PrevLogTerm: 2, LeaderCommit: 12})
						aeDone <- err
					}()
					waitRestoreSignal(t, targetTransport.pending)
					select {
					case err := <-aeDone:
						t.Fatalf("RPC reader bypassed ongoing Install: %v", err)
					default:
					}
					close(sourceTransport.release)
					waitRestoreSignal(t, finished)
					select {
					case err := <-aeDone:
						if err != nil {
							t.Fatal(err)
						}
					case <-time.After(5 * time.Second):
						t.Fatal("queued AE did not finish")
					}
				} else {
					if mode == "shutdown-body" {
						targetTransport.CloseStreams()
						targetTransport.TCPTransport.Close()
					}
					// Ошибка очистки после WAL не отменяет новый согласованный набор.
					if mode == "reap-error" {
						snaps.reapErr = errors.New("cleanup failure after durable restore")
					}
					close(sourceTransport.release)
					waitRestoreSignal(t, finished)
				}
				outcome := <-sourceTransport.response
				errorMode := mode == "config" || mode == "create" || mode == "write" || mode == "close" || mode == "open" || (mode == "shutdown-body" || mode == "reap-error")
				if (outcome.Error != nil) != errorMode {
					t.Fatalf("sender outcome=%+v", outcome)
				}
				if mode == "shutdown-body" {
					return
				}
				if body.read.Load() != int64(len(data)) {
					t.Fatalf("received body=%d want=%d", body.read.Load(), len(data))
				}
				source.mu.Lock()
				role := source.cmState.state
				term := source.cmState.currentTerm
				next, match := source.leaderState.nextIndex[1], source.leaderState.matchIndex[1]
				source.mu.Unlock()
				if mode == "term" || mode == "term-during-body" || mode == "term-before-wal" || mode == "term-after-wal" {
					if role != Follower || term != 3 || next != 0 || match != -1 {
						t.Fatalf("step down: role=%v term=%d next=%d match=%d", role, term, next, match)
					}
				} else if !errorMode {
					if next != 13 || match != 12 {
						t.Fatalf("snapshot acknowledgement not reflected: next=%d match=%d", next, match)
					}
					source.leaderSendAEsToPeer(1, 2, 0, false)
					if sourceTransport.calls.Load() != 1 || sourceTransport.ae.Load() != 1 {
						t.Fatalf("next cycle did not choose AE: snapshots=%d AE=%d", sourceTransport.calls.Load(), sourceTransport.ae.Load())
					}
				} else if next != 0 || match != -1 {
					t.Fatal("transport error advanced replication")
				}
				if mode == "write" && (snaps.sink.cancels != 1 || !strings.Contains(outcome.Error.Error(), "cancel injection")) {
					t.Fatal("operation/cleanup error lost")
				}
			})
		}
	}
}

func seedSnapshotTCPProfile(t *testing.T, atomicProfile bool, backend *store.MapStorage, snaps *store.InmemSnapshot, index int, data []byte, cfg Configuration) {
	t.Helper()
	if atomicProfile {
		seedSnapshotSet(t, backend, snaps, index, data, cfg)
		return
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
	for key, value := range map[string]int{"currentTerm": 2, "votedFor": -1, "lastSnapshotIndex": index, "lastSnapshotTerm": 2} {
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(value); err != nil {
			t.Fatal(err)
		}
		backend.Set(key, buf.Bytes())
	}
	backend.RewriteLog(nil)
}
func newSnapshotTCPProfileCM(t *testing.T, atomicProfile bool, id int, tr Transport, backend LogStorage, fsm FSM, ready <-chan any, snaps SnapshotStore) *ConsensusModule {
	t.Helper()
	if atomicProfile {
		return newAtomicTestCM(t, id, []int{1 - id}, tr, backend, fsm, ready, snaps)
	}
	return newLegacyTestCM(t, id, []int{1 - id}, tr, backend, fsm, ready, snaps)
}
