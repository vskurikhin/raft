package raft

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

const boundaryVoteScenario = "vote"

// boundaryStorage задерживает выбранный вызов до и после фактической записи.
// Наблюдение CM выполняется вызывающей горутиной, уже удерживающей cm.mu.
type boundaryStorage struct {
	AtomicStorage
	responses   chan RPCResponse
	selectWrite func(StateWrite) bool
	observe     func()
	entered     chan StateWrite
	release     chan struct{}
	durable     chan struct{}
	returned    chan struct{}
	once        sync.Once
	finish      sync.Once
	calls       int
	fatalDir    string
}

func (s *boundaryStorage) StoreState(w StateWrite) LogWriteResult {
	s.calls++
	if s.selectWrite == nil || !s.selectWrite(w) {
		return s.AtomicStorage.StoreState(w)
	}
	s.selectWrite = nil
	if s.observe != nil {
		s.observe()
	}
	s.entered <- w
	if s.fatalDir != "" {
		fmt.Println("BOUNDARY_ENTERED")
		path := filepath.Join(s.fatalDir, "log.dat")
		if err := os.Remove(path); err != nil {
			panic(err)
		}
		if err := os.Mkdir(path, 0700); err != nil {
			panic(err)
		}
	} else {
		<-s.release
	}
	result := s.AtomicStorage.StoreState(w)
	close(s.durable)
	if s.fatalDir == "" {
		<-s.returned
	}
	return result
}
func (s *boundaryStorage) unblock() {
	s.once.Do(func() { close(s.release) })
	s.finish.Do(func() { close(s.returned) })
}
func newBoundaryStorage(storage AtomicStorage) *boundaryStorage {
	return &boundaryStorage{AtomicStorage: storage, entered: make(chan StateWrite, 1), release: make(chan struct{}), durable: make(chan struct{}), returned: make(chan struct{})}
}

type boundaryTransport struct {
	Transport
	events      chan string
	voteTerm    int
	recordVotes bool
	peers       map[int]*ConsensusModule
	guard       <-chan struct{}
}

func (tr *boundaryTransport) RequestVote(id ServerID, args RequestVoteArgs) (RequestVoteReply, error) {
	if tr.guard != nil {
		select {
		case <-tr.guard:
		default:
			fmt.Println("EARLY_VOTE")
		}
	}
	if tr.recordVotes {
		tr.events <- boundaryVoteScenario
	}
	if peer := tr.peers[int(id)]; peer != nil {
		var reply RequestVoteReply
		err := peer.RequestVote(args, &reply)
		return reply, err
	}
	term := args.Term
	if tr.voteTerm > term {
		term = tr.voteTerm
	}
	return RequestVoteReply{RPCHeader: RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: int(id)}, Term: term}, nil
}
func (tr *boundaryTransport) AppendEntries(id ServerID, args AppendEntriesArgs) (AppendEntriesReply, error) {
	for _, e := range args.Entries {
		if string(e.Data) == "target=value" {
			tr.events <- "target-replication"
		}
	}
	if peer := tr.peers[int(id)]; peer != nil {
		var reply AppendEntriesReply
		err := peer.AppendEntries(args, &reply)
		return reply, err
	}
	return AppendEntriesReply{Term: args.Term, Success: false}, nil
}
func boundaryReceive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(10 * time.Second):
		t.Fatal("boundary event timed out")
	}
	var zero T
	return zero
}
func boundaryAbsent[T any](t *testing.T, ch <-chan T) {
	t.Helper()
	select {
	case value := <-ch:
		t.Fatalf("event preceded storage return: %+v", value)
	default:
	}
}
func newBoundaryCM(t *testing.T, id int, peers []int, storage AtomicStorage, tr Transport) *ConsensusModule {
	t.Helper()
	ready := make(chan any)
	cm := newConsensusModule(cmConfig{requireAtomicStorage: true, disableStatsOutput: true}, id, peers, tr, storage, newSnapshotTestFSM(), ready)
	cm.mu.Lock()
	cm.tickerTimeout = time.Hour
	cm.reelectionTimeout = time.Hour
	cm.checkQuorumTimeout = time.Hour
	cm.mu.Unlock()
	t.Cleanup(func() { close(ready); cm.Stop() })
	return cm
}
func seedBoundaryFile(t *testing.T, dir string) *store.FileStorage {
	t.Helper()
	fs := store.NewFileStorage(dir)
	fs.StoreState(StateWrite{State: PersistentState{CurrentTerm: 1, VotedFor: -1, LastSnapshotIndex: -1, LastSnapshotTerm: -1, SnapshotConfigIndex: -1}, Mode: ReplaceLog})
	return fs
}

var persistenceBoundaryCases = []string{
	boundaryVoteScenario, "vote-higher-term", "vote-higher-vote", "vote-reject-higher",
	"ae-append", "ae-commit", "ae-conflict", "ae-reject-higher", "ae-transfer-reject",
	"election", "timeout-now", "vote-reply-higher", "prevote-reply-higher", "ae-reply-higher",
}

func preparePersistenceBoundary(t *testing.T, name, dir string, fatal bool) (*ConsensusModule, *boundaryStorage, *boundaryTransport, func() RPCResponse) {
	t.Helper()
	fs := seedBoundaryFile(t, dir)
	gate := newBoundaryStorage(fs)
	tr := &boundaryTransport{Transport: transp.NewInmemTransport("boundary"), events: make(chan string, 64), recordVotes: true}
	cm := newBoundaryCM(t, 1, []int{2, 99}, gate, tr)
	// Все последующие изменения исходного состояния происходят до работы обработчика.
	cm.mu.Lock()
	if strings.Contains(name, "reject-higher") || name == "ae-conflict" {
		cm.cmState.log = []LogEntry{{Index: 0, Term: 1, Type: LogCommand, Data: []byte("old=value")}}
		cm.rebuildLastLogLocked()
		cm.rebuildTermIndexMapLocked()
		cm.markLogRewriteDirtyLocked()
	}
	if name == "ae-conflict" {
		cm.cmState.currentTerm = 2
	}
	if name == "ae-reply-higher" {
		cm.cmState.votedFor = 1
	}
	if name == "vote-reply-higher" || name == "ae-transfer-reject" {
		cm.cmState.state = Candidate
		cm.cmState.votedFor = 1
	}
	if name == "prevote-reply-higher" {
		cm.cmState.state = PreCandidate
	}
	if name == "ae-transfer-reject" {
		cm.cmState.candidateFromLeadershipTransfer.Store(true)
	}
	cm.persistToStorageLocked(persistSourceTest)
	cm.mu.Unlock()
	gate.calls = 0
	target := 1
	if name == "vote-higher-vote" {
		target = 2
	}
	gate.selectWrite = func(StateWrite) bool { return gate.calls == target }
	if fatal {
		gate.fatalDir = dir
	}
	t.Cleanup(gate.unblock)
	gate.responses = make(chan RPCResponse, 1)
	if name == "election" || name == "timeout-now" {
		tr.guard = gate.durable
	}
	invoke := func() RPCResponse {
		responses := gate.responses
		var command any
		switch name {
		case boundaryVoteScenario, "vote-higher-term", "vote-higher-vote", "vote-reject-higher":
			term := 1
			if name != boundaryVoteScenario {
				term = 2
			}
			command = &RequestVoteArgs{RPCHeader: RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: 2}, Term: term, CandidateID: 2, LastLogIndex: -1, LastLogTerm: -1}
		case "ae-append", "ae-commit", "ae-conflict", "ae-reject-higher", "ae-transfer-reject":
			args := aeArgs(-1, -1, -1, []LogEntry{{Index: 0, Term: 1, Type: LogCommand, Data: []byte("new=value")}})
			if name == "ae-commit" {
				args.LeaderCommit = 0
			}
			if name == "ae-conflict" {
				args.Term = 2
				args.Entries[0].Term = 2
			}
			if name == "ae-reject-higher" {
				args.Term = 2
				args.PrevLogIndex = 1
				args.PrevLogTerm = 1
				args.Entries = nil
			}
			if name == "ae-transfer-reject" {
				args.Term = 2
				args.Entries = nil
				args.PrevLogIndex = 1
			}
			command = &args
		case "timeout-now":
			command = &TimeoutNowRequest{RPCHeader: RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: 99}}
		case "election":
			cm.mu.Lock()
			cm.startElectionLocked()
			cm.mu.Unlock()
			return RPCResponse{}
		case "vote-reply-higher":
			tr.voteTerm = 2
			var votes atomic.Int32
			votes.Store(1)
			cm.requestVoteFromPeer(2, 1, 3, false, &votes)
			return RPCResponse{}
		case "prevote-reply-higher":
			replies := make(chan *RequestPreVoteReply, 1)
			replies <- &RequestPreVoteReply{Term: 2, VoteGranted: false}
			cm.collectPreVoteReplies(3, replies)
			return RPCResponse{}
		case "ae-reply-higher":
			// Ответ относится к отправке бывшего лидера: к его приходу узел уже ведомый.
			// Более высокий терм всё равно принимается, лидерские карты не заполняются.
			cm.handleAEReply(2, 1, 0, 0, AppendEntriesReply{Term: 2, Success: false}, 0)
			return RPCResponse{}
		}
		cm.handleRPC(RPC{Command: command, RespChan: responses})
		return <-responses
	}
	return cm, gate, tr, invoke
}

func TestPersistenceBoundary(t *testing.T) {
	if child := os.Getenv("RAFT_BOUNDARY_CHILD"); child != "" {
		dir := os.Getenv("RAFT_BOUNDARY_DIR")
		if dir == "" {
			t.Fatal("child requires temporary directory")
		}
		_, _, _, invoke := preparePersistenceBoundary(t, child, dir, true)
		invoke()
		fmt.Println("UNEXPECTED_RETURN")
		return
	}
	for _, name := range persistenceBoundaryCases {
		t.Run(name, func(t *testing.T) {
			cm, gate, tr, invoke := preparePersistenceBoundary(t, name, t.TempDir(), false)
			done := make(chan RPCResponse, 1)
			finished := make(chan struct{})
			go func() { defer close(finished); done <- invoke() }()
			t.Cleanup(func() { gate.unblock(); boundaryReceive(t, finished) })
			write := boundaryReceive(t, gate.entered)
			boundaryAbsent(t, done)
			boundaryAbsent(t, gate.responses)
			if name == "ae-commit" && cm.fsm.(*snapshotTestFSM).getState("new") != "" {
				t.Fatal("entry applied before storage return")
			}
			if name == "election" || name == "timeout-now" {
				boundaryAbsent(t, tr.events)
			}
			gate.once.Do(func() { close(gate.release) })
			boundaryReceive(t, gate.durable)
			// Реальная запись завершена, но StoreState ещё не вернулся.
			boundaryAbsent(t, done)
			boundaryAbsent(t, gate.responses)
			if name == "ae-commit" && cm.fsm.(*snapshotTestFSM).getState("new") != "" {
				t.Fatal("entry applied before storage return")
			}
			if name == "election" || name == "timeout-now" {
				boundaryAbsent(t, tr.events)
			}
			gate.finish.Do(func() { close(gate.returned) })
			response := boundaryReceive(t, done)
			if response.Error != nil {
				t.Fatal(response.Error)
			}
			switch reply := response.Reply.(type) {
			case *RequestVoteReply:
				if reply.VoteGranted != (name != "vote-reject-higher") || reply.Term != write.State.CurrentTerm {
					t.Fatalf("unexpected vote response: %+v", reply)
				}
			case *AppendEntriesReply:
				rejected := name == "ae-reject-higher" || name == "ae-transfer-reject"
				if reply.Success == rejected || reply.Term != write.State.CurrentTerm {
					t.Fatalf("unexpected AE response: %+v", reply)
				}
			case *TimeoutNowResponse:
				if !reply.Success || reply.Term != write.State.CurrentTerm {
					t.Fatalf("unexpected TimeoutNow response: %+v", reply)
				}
			}
			if name == "election" || name == "timeout-now" {
				boundaryReceive(t, tr.events)
				boundaryReceive(t, tr.events)
			}
			state, logs, err := gate.LoadState()
			if err != nil || state.CurrentTerm != write.State.CurrentTerm {
				t.Fatalf("recovered state=%+v error=%v", state, err)
			}
			wantVote := -1
			switch name {
			case boundaryVoteScenario, "vote-higher-term", "vote-higher-vote":
				wantVote = 2
			case "election", "timeout-now":
				wantVote = 1
			}
			if state.VotedFor != wantVote || state.LastSnapshotIndex != -1 || state.SnapshotID != "" {
				t.Fatalf("unexpected persistent vote/snapshot: %+v want_vote=%d", state, wantVote)
			}
			if name == "ae-append" || name == "ae-commit" || name == "ae-conflict" {
				if len(logs) != 1 || logs[0].Index != 0 || string(logs[0].Data) != "new=value" {
					t.Fatalf("accepted entries not persisted: %+v", logs)
				}
			}
			cm.mu.Lock()
			term := cm.cmState.currentTerm
			cm.mu.Unlock()
			if term != state.CurrentTerm {
				t.Fatalf("term mismatch: %d %+v", term, state)
			}
			t.Logf("entered=%+v; before_write=no_response; after_sync_before_return=no_response; returned=%+v; recovered=%+v", write.State, response.Reply, state)
		})
	}
}

func TestPersistenceBoundaryFatal(t *testing.T) {
	for _, name := range persistenceBoundaryCases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPersistenceBoundary$")
			for _, e := range os.Environ() {
				if !strings.HasPrefix(e, "RAFT_BOUNDARY_") {
					cmd.Env = append(cmd.Env, e)
				}
			}
			cmd.Env = append(cmd.Env, "RAFT_BOUNDARY_CHILD="+name, "RAFT_BOUNDARY_DIR="+t.TempDir())
			var stdout, stderr bytes.Buffer
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			err := cmd.Run()
			out := append(bytes.Clone(stdout.Bytes()), stderr.Bytes()...)
			if err == nil || ctx.Err() != nil || cmd.ProcessState.ExitCode() != 1 || !strings.Contains(string(out), "BOUNDARY_ENTERED") || !strings.Contains(string(out), "FileStorage.StoreState") || strings.Contains(string(out), "UNEXPECTED_RETURN") || strings.Contains(string(out), "EARLY_VOTE") {
				t.Fatalf("unexpected child failure: %v output=%s", err, out)
			}
			t.Logf("scenario=%s rc=%d stdout=%q stderr=%q", name, cmd.ProcessState.ExitCode(), stdout.String(), stderr.String())
		})
	}
}

func runLeaderPersistenceBoundary(t *testing.T, size int, fatal bool) {
	t.Helper()
	dir := t.TempDir()
	fs := seedBoundaryFile(t, dir)
	gate := newBoundaryStorage(fs)
	tr := &boundaryTransport{Transport: transp.NewInmemTransport("boundary-leader"), events: make(chan string, 64), peers: make(map[int]*ConsensusModule)}
	peers := []int(nil)
	if size == 3 {
		peers = []int{2, 99}
	}
	for _, id := range peers {
		other := []int{1}
		for _, p := range peers {
			if p != id {
				other = append(other, p)
			}
		}
		tr.peers[id] = newBoundaryCM(t, id, other, seedBoundaryFile(t, t.TempDir()), transp.NewInmemTransport("boundary-peer"))
	}
	cm := newBoundaryCM(t, 1, peers, gate, tr)
	// Обычные выборы получают голоса настоящих обработчиков соседей.
	cm.mu.Lock()
	cm.startElectionLocked()
	cm.mu.Unlock()
	waitBoundaryLeader(t, cm)
	if err := boundaryReceive(t, cm.Apply([]byte("seed=value"), time.Second).ErrorCh()); err != nil {
		t.Fatal(err)
	}
	var beforeIndex, seenSelf, seenTracker, seenCommit int
	cm.mu.Lock()
	beforeIndex = cm.cmState.lastLogIndex
	gate.selectWrite = func(w StateWrite) bool {
		for _, e := range w.Entries {
			if string(e.Data) == "target=value" {
				return true
			}
		}
		return false
	}
	gate.observe = func() {
		seenSelf = cm.leaderState.matchIndex[cm.id]
		seenTracker = cm.leaderState.commitmentTracker.matchIndex[cm.id]
		seenCommit = cm.cmState.commitIndex
	}
	if fatal {
		gate.fatalDir = dir
	}
	cm.mu.Unlock()
	t.Cleanup(gate.unblock)
	t.Log("phase=submit-target")
	future := cm.Apply([]byte("target=value"), time.Second)
	if fatal {
		err := boundaryReceive(t, future.ErrorCh())
		fmt.Printf("UNEXPECTED_RETURN future=%v\n", err)
		return
	}
	t.Log("phase=await-storage")
	write := boundaryReceive(t, gate.entered)
	if seenSelf != beforeIndex || seenTracker != beforeIndex || seenCommit != beforeIndex {
		t.Fatalf("unsaved entry counted: self=%d tracker=%d commit=%d before=%d", seenSelf, seenTracker, seenCommit, beforeIndex)
	}
	boundaryAbsent(t, future.ErrorCh())
	boundaryAbsent(t, tr.events)
	gate.once.Do(func() { close(gate.release) })
	boundaryReceive(t, gate.durable)
	boundaryAbsent(t, future.ErrorCh())
	boundaryAbsent(t, tr.events)
	gate.finish.Do(func() { close(gate.returned) })
	t.Log("phase=await-commit")
	if err := boundaryReceive(t, future.ErrorCh()); err != nil {
		t.Fatal(err)
	}
	if size == 3 {
		boundaryReceive(t, tr.events)
	}
	state, logs, err := fs.LoadState()
	if err != nil || state.CurrentTerm != write.State.CurrentTerm || string(logs[len(logs)-1].Data) != "target=value" {
		t.Fatalf("lost committed entry: %+v %+v %v", state, logs, err)
	}
	t.Logf("voters=%d held_self=%d held_tracker=%d held_commit=%d; no_future_or_replication_before_return; after_release=future_success full_log=%+v", size, seenSelf, seenTracker, seenCommit, logs)
}

func TestLeaderPersistenceBoundary(t *testing.T) {
	if child := os.Getenv("RAFT_LEADER_BOUNDARY_CHILD"); child != "" {
		size := 1
		if child == "three" {
			size = 3
		}
		runLeaderPersistenceBoundary(t, size, true)
		return
	}
	for _, size := range []int{1, 3} {
		t.Run(fmt.Sprint(size), func(t *testing.T) { runLeaderPersistenceBoundary(t, size, false) })
	}
}
func TestLeaderPersistenceBoundaryFatal(t *testing.T) {
	for _, size := range []string{"one", "three"} {
		t.Run(size, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLeaderPersistenceBoundary$")
			for _, e := range os.Environ() {
				if !strings.HasPrefix(e, "RAFT_LEADER_BOUNDARY_") {
					cmd.Env = append(cmd.Env, e)
				}
			}
			cmd.Env = append(cmd.Env, "RAFT_LEADER_BOUNDARY_CHILD="+size)
			var stdout, stderr bytes.Buffer
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			err := cmd.Run()
			out := append(bytes.Clone(stdout.Bytes()), stderr.Bytes()...)
			if err == nil || ctx.Err() != nil || cmd.ProcessState.ExitCode() != 1 || !strings.Contains(string(out), "BOUNDARY_ENTERED") || !strings.Contains(string(out), "FileStorage.StoreState") || strings.Contains(string(out), "UNEXPECTED_RETURN") {
				t.Fatalf("unexpected leader child result: %v output=%s", err, out)
			}
			t.Logf("voters=%s rc=%d stdout=%q stderr=%q", size, cmd.ProcessState.ExitCode(), stdout.String(), stderr.String())
		})
	}
}

func waitBoundaryLeader(t *testing.T, cm *ConsensusModule) {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	for {
		cm.mu.Lock()
		leader := cm.cmState.state == Leader
		cm.mu.Unlock()
		if leader {
			return
		}
		select {
		case <-ticker.C:
		case <-timer.C:
			t.Fatal("leader election timed out")
		}
	}
}
