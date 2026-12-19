package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/raft/contract"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

// protocolFailureSeam имитирует ошибку при выполнении выбранной файловой операции.
func protocolFailureSeam(base writeSeam, phase string) writeSeam {
	fail := func(name string) error {
		if name != phase {
			return nil
		}
		fmt.Printf("FAILPOINT=%s\n", name)
		return fmt.Errorf("injected protocol persistence failure: %s", name)
	}
	w := base
	w.openLog = func(d, n string) (writeAtFile, int64, error) {
		if err := fail("openLog"); err != nil {
			return nil, 0, err
		}
		return base.openLog(d, n)
	}
	w.createTmp = func(d, n string) (writeAtFile, error) {
		if err := fail("createTmp"); err != nil {
			return nil, err
		}
		return base.createTmp(d, n)
	}
	w.writeLog = func(f writeAtFile, b []byte, o int64) error {
		if err := fail("writeLog"); err != nil {
			return err
		}
		return base.writeLog(f, b, o)
	}
	w.writeHeader = func(f writeAtFile, b []byte) error {
		if err := fail("writeHeader"); err != nil {
			return err
		}
		return base.writeHeader(f, b)
	}
	w.writePayload = func(f writeAtFile, b []byte) error {
		if err := fail("writePayload"); err != nil {
			return err
		}
		return base.writePayload(f, b)
	}
	w.syncFile = func(f writeAtFile) error {
		if err := fail("syncFile"); err != nil {
			return err
		}
		return base.syncFile(f)
	}
	w.closeFile = func(f writeAtFile) error { return errors.Join(base.closeFile(f), fail("closeFile")) }
	w.rename = func(d, a, b string) error {
		if err := fail("rename"); err != nil {
			return err
		}
		return base.rename(d, a, b)
	}
	w.syncDir = func(d string) error {
		if err := fail("syncDir"); err != nil {
			return err
		}
		return base.syncDir(d)
	}
	return w
}
func protocolFailurePhases(kind string) []string {
	if kind == "base" {
		return []string{"none", "createTmp", "writeHeader", "writePayload", "syncFile", "closeFile", "rename", "syncDir"}
	}
	return []string{"none", "openLog", "writeLog", "syncFile", "closeFile"}
}
func TestAtomicProtocolFileFailure(t *testing.T) {
	if kind := os.Getenv("RAFT_FILE_BOUNDARY_KIND"); kind != "" {
		dir := os.Getenv("RAFT_FILE_BOUNDARY_DIR")
		if dir == "" {
			t.Fatal("child requires temporary directory")
		}
		fs := NewFileStorage(dir)
		state := initialAtomicState()
		state.CurrentTerm = 2
		initial := []contract.LogEntry{{Index: 0, Term: 1, Type: contract.LogCommand, Data: []byte("old")}}
		fs.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog, Entries: initial})
		ready := make(chan any)
		tr := transp.NewInmemTransport("file-boundary")
		cm := raft.NewConsensusModule(1, []int{2, 99}, tr, fs, raft.NewCommitChannelFSM(make(chan raft.CommitEntry, 16)), ready)
		fs.write = protocolFailureSeam(defaultWriteSeam(), os.Getenv("RAFT_FILE_BOUNDARY_PHASE"))
		var success bool
		if kind == "state" {
			var reply raft.RequestVoteReply
			err := cm.RequestVote(raft.RequestVoteArgs{RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersion, ServerID: 2}, Term: 2, CandidateID: 2, LastLogIndex: 0, LastLogTerm: 1}, &reply)
			if err != nil {
				t.Fatal(err)
			}
			success = reply.VoteGranted
		} else {
			index, prev, term := 1, 0, 1
			if kind == "base" {
				index, prev, term = 0, -1, -1
			}
			var reply raft.AppendEntriesReply
			err := cm.AppendEntries(raft.AppendEntriesArgs{RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersion, ServerID: 99}, Term: 2, LeaderID: 99, PrevLogIndex: prev, PrevLogTerm: term, LeaderCommit: -1, Entries: []raft.LogEntry{{Index: index, Term: 2, Type: raft.LogCommand, Data: []byte("new")}}}, &reply)
			if err != nil {
				t.Fatal(err)
			}
			success = reply.Success
		}
		fmt.Printf("PUBLIC_RETURN success=%t\n", success)
		close(ready)
		cm.Stop()
		tr.Close()
		if !success {
			t.Fatal("control RPC did not succeed")
		}
		return
	}
	for _, kind := range []string{"state", "append", "base"} {
		for _, phase := range protocolFailurePhases(kind) {
			t.Run(kind+"/"+phase, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAtomicProtocolFileFailure$")
				for _, e := range os.Environ() {
					if !strings.HasPrefix(e, "RAFT_FILE_BOUNDARY_") {
						cmd.Env = append(cmd.Env, e)
					}
				}
				cmd.Env = append(cmd.Env, "RAFT_FILE_BOUNDARY_KIND="+kind, "RAFT_FILE_BOUNDARY_PHASE="+phase, "RAFT_FILE_BOUNDARY_DIR="+t.TempDir())
				var stdout, stderr bytes.Buffer
				cmd.Stdout, cmd.Stderr = &stdout, &stderr
				err := cmd.Run()
				out := append(bytes.Clone(stdout.Bytes()), stderr.Bytes()...)
				if ctx.Err() != nil {
					t.Fatalf("child timed out: %s", out)
				}
				if phase == "none" {
					if err != nil || !strings.Contains(string(out), "PUBLIC_RETURN success=true") {
						t.Fatalf("control failed: %v %s", err, out)
					}
				} else if err == nil || cmd.ProcessState.ExitCode() != 1 || !strings.Contains(string(out), "FAILPOINT="+phase) || !strings.Contains(string(out), "FileStorage.StoreState") || !strings.Contains(string(out), "injected protocol persistence failure: "+phase) || strings.Contains(string(out), "PUBLIC_RETURN") {
					t.Fatalf("unexpected public storage failure: %v %s", err, out)
				}
				t.Logf("kind=%s phase=%s rc=%d stdout=%q stderr=%q", kind, phase, cmd.ProcessState.ExitCode(), stdout.String(), stderr.String())
			})
		}
	}
}

func TestAtomicProtocolNoopNoIO(t *testing.T) {
	fs := NewFileStorage(t.TempDir())
	state := initialAtomicState()
	state.CurrentTerm = 2
	entries := []contract.LogEntry{{Index: 0, Term: 1, Type: contract.LogCommand, Data: []byte("retained")}}
	fs.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog, Entries: entries})
	ready := make(chan any)
	tr := transp.NewInmemTransport("noop-boundary")
	cm := raft.NewConsensusModule(1, []int{2, 99}, tr, fs, raft.NewCommitChannelFSM(make(chan raft.CommitEntry, 16)), ready)
	defer func() { close(ready); cm.Stop(); tr.Close() }()
	var operations []string
	fs.write = upgradeFailureSeam(defaultWriteSeam(), -1, &operations)
	for _, repeat := range []bool{false, true} {
		args := raft.AppendEntriesArgs{RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersion, ServerID: 99}, Term: 2, LeaderID: 99, PrevLogIndex: 0, PrevLogTerm: 1, LeaderCommit: -1}
		if repeat {
			args.PrevLogIndex = -1
			args.PrevLogTerm = -1
			args.Entries = entries
		}
		var reply raft.AppendEntriesReply
		if err := cm.AppendEntries(args, &reply); err != nil || !reply.Success {
			t.Fatalf("no-op reply=%+v error=%v", reply, err)
		}
	}
	var reply raft.RequestPreVoteReply
	if err := cm.RequestPreVote(raft.RequestPreVoteArgs{RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersion, ServerID: 2}, Term: 3, LastLogIndex: 0, LastLogTerm: 1}, &reply); err != nil {
		t.Fatal(err)
	}
	if len(operations) != 0 {
		t.Fatalf("no-op caused file operations: %v", operations)
	}
	got, logs, err := fs.LoadState()
	if err != nil || got.CurrentTerm != 2 || got.VotedFor != -1 || len(logs) != 1 || string(logs[0].Data) != "retained" {
		t.Fatalf("no-op changed state: %+v %+v %v", got, logs, err)
	}
	t.Log("heartbeat, repeated AE and PreVote: zero write/sync/rename operations")
}
