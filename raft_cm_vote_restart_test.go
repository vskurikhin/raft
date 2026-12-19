package raft

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

const (
	voteRestartEnv    = "RAFT_VOTE_RESTART_SPEC"
	voteRestartPrefix = "VOTE_RESTART "
)

type voteRestartX struct {
	State   PersistentState
	Entries []LogEntry
}

type voteRestartSpec struct {
	Dir      string
	Action   string
	Scenario string
	Cut      string
	Write    int
	Expected voteRestartX
}

type voteRestartEvent struct {
	Name    string
	X       voteRestartX
	Request any `json:",omitempty"`
	Reply   any `json:",omitempty"`
}

type restartVoteExchange struct {
	Request RequestVoteArgs
	Reply   RequestVoteReply
}

type voteRestartTransport struct {
	Transport
	votes chan restartVoteExchange
}

func (tr *voteRestartTransport) RequestVote(id ServerID, args RequestVoteArgs) (RequestVoteReply, error) {
	// Достижимый отказ: каждый сосед уже проголосовал за себя в этом терме.
	// Лидер не избирается, поэтому журнал остаётся без новых записей.
	reply := RequestVoteReply{RPCHeader: RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: int(id)}, Term: args.Term}
	tr.votes <- restartVoteExchange{Request: args, Reply: reply}
	return reply, nil
}

func voteRestartInitial(scenario string) voteRestartX {
	x := voteRestartX{State: PersistentState{
		CurrentTerm: 1, VotedFor: -1, LastSnapshotIndex: -1, LastSnapshotTerm: -1, SnapshotConfigIndex: -1,
	}}
	if scenario != boundaryVoteScenario && scenario != "vote-with-log" {
		x.State.VotedFor = 99
	}
	if scenario == "vote-with-log" || scenario == "higher-term" {
		x.Entries = []LogEntry{{Index: 0, Term: 1, Type: LogNoop}}
	}
	return x
}

func voteRestartExpected(spec voteRestartSpec) voteRestartX {
	x := voteRestartInitial(spec.Scenario)
	if spec.Cut == "before-store" && spec.Write == 1 {
		return x
	}
	if spec.Scenario != boundaryVoteScenario && spec.Scenario != "vote-with-log" {
		x.State.CurrentTerm = 2
	}
	x.State.VotedFor = 2
	switch spec.Scenario {
	case "higher-term":
		x.State.VotedFor = -1
	case "election", "timeout-now":
		x.State.VotedFor = 1
	case "higher-vote":
		if (spec.Cut == "after-store" && spec.Write == 1) || (spec.Cut == "before-store" && spec.Write == 2) {
			x.State.VotedFor = -1
		}
	}
	return x
}

func TestRequestVoteAfterRestart(t *testing.T) {
	if path := os.Getenv(voteRestartEnv); path != "" {
		runVoteRestartChild(t, path)
		return
	}
	var cases []voteRestartSpec
	for _, scenario := range []string{boundaryVoteScenario, "vote-with-log", "higher-vote", "higher-term", "election", "timeout-now"} {
		cases = append(cases, voteRestartSpec{Scenario: scenario, Cut: "after-reply"})
	}
	for _, scenario := range []string{"higher-vote", "election", "timeout-now"} {
		writes := 1
		if scenario == "higher-vote" {
			writes = 2
		}
		for n := 1; n <= writes; n++ {
			for _, cut := range []string{"before-store", "after-store"} {
				cases = append(cases, voteRestartSpec{Scenario: scenario, Cut: cut, Write: n})
			}
		}
	}
	for _, spec := range cases {
		t.Run(fmt.Sprintf("%s/%s/%d", spec.Scenario, spec.Cut, spec.Write), func(t *testing.T) {
			spec.Dir = t.TempDir()
			initial := voteRestartInitial(spec.Scenario)
			store.NewFileStorage(spec.Dir).StoreState(StateWrite{State: initial.State, Mode: ReplaceLog, Entries: initial.Entries})
			spec.Action = "trigger"
			spec.Expected = initial
			checkpoint := runVoteRestartProcess(t, spec, true)
			want := voteRestartExpected(spec)
			if spec.Cut == "after-reply" {
				assertVoteRestartX(t, checkpoint, want)
			}
			// Каждый новый процесс сначала проверяет восстановленный X, затем RPC.
			for range 2 {
				spec.Action = "verify"
				spec.Expected = want
				want = runVoteRestartProcess(t, spec, true)
			}
			spec.Action = "read"
			spec.Expected = want
			assertVoteRestartX(t, runVoteRestartProcess(t, spec, false), want)
		})
	}
}

func runVoteRestartProcess(t *testing.T, spec voteRestartSpec, kill bool) voteRestartX {
	t.Helper()
	marker := filepath.Join(t.TempDir(), "child.json")
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(marker, raw, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRequestVoteAfterRestart$")
	for _, value := range os.Environ() {
		if !strings.HasPrefix(value, voteRestartEnv+"=") {
			cmd.Env = append(cmd.Env, value)
		}
	}
	cmd.Env = append(cmd.Env, voteRestartEnv+"="+marker)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer stdin.Close()
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waited := false
	defer func() {
		if !waited {
			if err := cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
				t.Errorf("cleanup kill: %v", err)
			}
			if err := cmd.Wait(); err != nil {
				t.Logf("cleanup wait: %v", err)
			}
		}
	}()
	scanner := bufio.NewScanner(stdout)
	var lines []string
	var checkpoint voteRestartX
	reached := false
	for scanner.Scan() {
		line := scanner.Text()
		lines = append(lines, line)
		if !strings.HasPrefix(line, voteRestartPrefix) {
			continue
		}
		var event voteRestartEvent
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, voteRestartPrefix)), &event); err != nil {
			t.Fatal(err)
		}
		if event.Name == "checkpoint" {
			checkpoint, reached = event.X, true
			if kill {
				if err := cmd.Process.Kill(); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	waitErr := cmd.Wait()
	waited = true
	t.Logf("action=%s scenario=%s cut=%s write=%d rc=%d outcome=%v stdout=%q stderr=%q",
		spec.Action, spec.Scenario, spec.Cut, spec.Write, cmd.ProcessState.ExitCode(), waitErr, strings.Join(lines, "\n"), stderr.String())
	if ctx.Err() != nil || scanner.Err() != nil || !reached || strings.Contains(stderr.String(), "DATA RACE") {
		t.Fatalf("child checkpoint failed: context=%v scan=%v reached=%t", ctx.Err(), scanner.Err(), reached)
	}
	if kill {
		status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus)
		if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
			t.Fatalf("expected SIGKILL, got %v", waitErr)
		}
	} else if waitErr != nil {
		t.Fatal(waitErr)
	}
	return checkpoint
}

func readVoteRestartX(t *testing.T, fs AtomicStorage) voteRestartX {
	t.Helper()
	s, entries, err := fs.LoadState()
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) == 0 {
		entries = nil
	}
	return voteRestartX{State: s, Entries: entries}
}

func assertVoteRestartX(t *testing.T, got, want voteRestartX) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("persistent state mismatch: got=%+v want=%+v", got, want)
	}
}

func emitVoteRestart(t *testing.T, event voteRestartEvent) {
	t.Helper()
	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintln(os.Stdout, voteRestartPrefix+string(raw)); err != nil {
		t.Fatal(err)
	}
}

func runVoteRestartChild(t *testing.T, marker string) {
	t.Helper()
	raw, err := os.ReadFile(marker)
	if err != nil {
		t.Fatal(err)
	}
	var spec voteRestartSpec
	if err := json.Unmarshal(raw, &spec); err != nil {
		t.Fatal(err)
	}
	if !filepath.IsAbs(spec.Dir) || filepath.Base(marker) != "child.json" {
		t.Fatal("child requires an explicit isolated data directory and marker")
	}
	fs := store.NewFileStorage(spec.Dir)
	gate := newBoundaryStorage(fs)
	receiver := transp.NewInmemTransport("vote-restart-receiver")
	sender := transp.NewInmemTransport("vote-restart-sender")
	t.Cleanup(receiver.Close)
	t.Cleanup(sender.Close)
	sender.Connect(1, receiver)
	tr := &voteRestartTransport{Transport: receiver, votes: make(chan restartVoteExchange, 4)}
	cm := newBoundaryCM(t, 1, []int{2, 99}, gate, tr)
	t.Cleanup(gate.unblock)
	x := readVoteRestartX(t, fs)
	assertVoteRestartX(t, x, spec.Expected)
	assertVoteRestartCM(t, cm, x)
	emitVoteRestart(t, voteRestartEvent{Name: "reopened", X: x})
	switch spec.Action {
	case "trigger":
		x = triggerVoteRestart(t, spec, cm, gate, tr, sender)
	case "verify":
		x = verifyRestartVotes(t, sender, fs, x)
	case "read":
	default:
		t.Fatalf("unknown child action %q", spec.Action)
	}
	emitVoteRestart(t, voteRestartEvent{Name: "checkpoint", X: x})
	if spec.Action != "read" {
		var b [1]byte
		if _, err := os.Stdin.Read(b[:]); err != nil {
			t.Fatal(err)
		}
		t.Fatal("unexpected child release without kill")
	}
}

func assertVoteRestartCM(t *testing.T, cm *ConsensusModule, x voteRestartX) {
	t.Helper()
	cm.mu.Lock()
	defer cm.mu.Unlock()
	s := &cm.cmState
	if cm.atomicStorage == nil || s.state != Follower || s.currentTerm != x.State.CurrentTerm ||
		s.votedFor != x.State.VotedFor || s.lastSnapshotIndex != x.State.LastSnapshotIndex ||
		s.lastSnapshotTerm != x.State.LastSnapshotTerm || len(s.log) != len(x.Entries) {
		t.Fatalf("CM did not restore atomic state: term=%d vote=%d snapshot=(%d,%d) log=%v", s.currentTerm, s.votedFor, s.lastSnapshotIndex, s.lastSnapshotTerm, s.log)
	}
	for i := range s.log {
		if !reflect.DeepEqual(s.log[i], x.Entries[i]) {
			t.Fatalf("CM log mismatch at %d", i)
		}
	}
}

func restartVoteArgs(x voteRestartX, candidate, term int) RequestVoteArgs {
	args := RequestVoteArgs{RPCHeader: RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: candidate},
		CandidateID: candidate, Term: term, LastLogIndex: -1, LastLogTerm: -1}
	if n := len(x.Entries); n > 0 {
		args.LastLogIndex, args.LastLogTerm = x.Entries[n-1].Index, x.Entries[n-1].Term
	}
	return args
}

func receiveRestartVote(t *testing.T, sender *transp.InmemTransport, fs AtomicStorage, args RequestVoteArgs, granted bool) voteRestartX {
	t.Helper()
	reply, err := sender.RequestVote(1, args)
	if err != nil || reply.VoteGranted != granted || reply.Term < args.Term {
		t.Fatalf("unexpected RequestVote result: args=%+v reply=%+v err=%v", args, reply, err)
	}
	x := readVoteRestartX(t, fs)
	if reply.Term != x.State.CurrentTerm || (granted && (reply.Term != args.Term || x.State.VotedFor != args.CandidateID)) {
		t.Fatalf("reply disagrees with durable vote: args=%+v reply=%+v X=%+v", args, reply, x)
	}
	emitVoteRestart(t, voteRestartEvent{Name: "vote-received", X: x, Request: args, Reply: reply})
	return x
}

func triggerVoteRestart(t *testing.T, spec voteRestartSpec, cm *ConsensusModule, gate *boundaryStorage, tr *voteRestartTransport, sender *transp.InmemTransport) voteRestartX {
	t.Helper()
	if spec.Cut == "after-reply" {
		performRestartTransition(t, spec, cm, gate.AtomicStorage, tr, sender)
		return readVoteRestartX(t, gate.AtomicStorage)
	}
	gate.calls = 0
	gate.selectWrite = func(StateWrite) bool { return gate.calls == spec.Write }
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		performRestartTransition(t, spec, cm, gate.AtomicStorage, tr, sender)
	}()
	t.Cleanup(func() { gate.unblock(); boundaryReceive(t, finished) })
	w := boundaryReceive(t, gate.entered)
	if spec.Cut == "after-store" {
		gate.once.Do(func() { close(gate.release) })
		boundaryReceive(t, gate.durable)
	}
	boundaryAbsent(t, finished)
	boundaryAbsent(t, tr.votes)
	x := readVoteRestartX(t, gate.AtomicStorage)
	assertVoteRestartX(t, x, voteRestartExpected(spec))
	emitVoteRestart(t, voteRestartEvent{Name: spec.Cut, X: x, Request: w})
	return x
}

func performRestartTransition(t *testing.T, spec voteRestartSpec, cm *ConsensusModule, fs AtomicStorage, tr *voteRestartTransport, sender *transp.InmemTransport) {
	t.Helper()
	x := spec.Expected
	switch spec.Scenario {
	case boundaryVoteScenario, "vote-with-log", "higher-vote", "higher-term":
		term := 1
		if strings.HasPrefix(spec.Scenario, "higher-") {
			term = 2
		}
		args := restartVoteArgs(x, 2, term)
		if spec.Scenario == "higher-term" {
			args.LastLogIndex, args.LastLogTerm = -1, -1
		}
		receiveRestartVote(t, sender, fs, args, spec.Scenario != "higher-term")
	case "election":
		func() {
			cm.mu.Lock()
			defer cm.mu.Unlock()
			cm.startElectionLocked()
		}()
	case "timeout-now":
		args := TimeoutNowRequest{RPCHeader: RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: 99}}
		reply, err := sender.TimeoutNow(1, args)
		if err != nil || !reply.Success || reply.Term != 2 {
			t.Fatalf("unexpected TimeoutNow result: %+v %v", reply, err)
		}
		emitVoteRestart(t, voteRestartEvent{Name: "timeout-received", X: readVoteRestartX(t, fs), Request: args, Reply: reply})
	default:
		t.Fatalf("unknown scenario %q", spec.Scenario)
	}
	if spec.Scenario == "election" || spec.Scenario == "timeout-now" {
		peers := make(map[int]bool)
		for range 2 {
			exchange := boundaryReceive(t, tr.votes)
			args, reply := exchange.Request, exchange.Reply
			if args.Term != 2 || args.CandidateID != 1 || args.ServerID != 1 || args.LastLogIndex != -1 ||
				args.LastLogTerm != -1 || args.LeadershipTransfer != (spec.Scenario == "timeout-now") ||
				(reply.ServerID != 2 && reply.ServerID != 99) || peers[reply.ServerID] {
				t.Fatalf("unexpected outgoing RequestVote: %+v", exchange)
			}
			peers[reply.ServerID] = true
			emitVoteRestart(t, voteRestartEvent{Name: "self-vote-sent", X: readVoteRestartX(t, fs), Request: args, Reply: reply})
		}
	}
}

func verifyRestartVotes(t *testing.T, sender *transp.InmemTransport, fs AtomicStorage, x voteRestartX) voteRestartX {
	t.Helper()
	term := x.State.CurrentTerm
	assertVoteRestartX(t, receiveRestartVote(t, sender, fs, restartVoteArgs(x, 2, term-1), false), x)
	if x.State.VotedFor == -1 {
		// Отсутствие голоса в новом терме не запрещает первый допустимый запрос.
		want := x
		want.State.VotedFor = 2
		x = receiveRestartVote(t, sender, fs, restartVoteArgs(x, 2, term), true)
		assertVoteRestartX(t, x, want)
	}
	if x.State.VotedFor == 1 {
		// Узел не посылает RequestVote самому себе; оба других voter получают отказ.
		for _, id := range []int{2, 99} {
			assertVoteRestartX(t, receiveRestartVote(t, sender, fs, restartVoteArgs(x, id, term), false), x)
		}
		return x
	}
	a, b := x.State.VotedFor, 99
	if a == b {
		b = 2
	}
	assertVoteRestartX(t, receiveRestartVote(t, sender, fs, restartVoteArgs(x, b, term), false), x)
	assertVoteRestartX(t, receiveRestartVote(t, sender, fs, restartVoteArgs(x, a, term), true), x)
	assertVoteRestartX(t, receiveRestartVote(t, sender, fs, restartVoteArgs(x, b, term), false), x)
	return x
}
