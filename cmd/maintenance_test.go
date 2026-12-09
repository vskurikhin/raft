package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/kvservice"
	"github.com/vskurikhin/raft/pkg/raft/contract"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

func TestMaintenanceParser(t *testing.T) {
	valid := `{"operation":"status","requestID":"one","timeout":1}`
	for _, line := range []string{valid, `{"operation":"add-nonvoter","requestID":"two","timeout":300000,"expectedTerm":2,"expectedConfigIndex":0,"serverID":3,"address":"127.0.0.1:1234"}`} {
		if _, err := parseMaintenanceRequest([]byte(line)); err != nil {
			t.Fatal(err)
		}
	}
	for _, line := range []string{
		`null`, `{}`, valid + valid, strings.Repeat(" ", maintenanceLineLimit+1),
		strings.Replace(valid, `"timeout":1`, `"timeout":1.5`, 1),
		strings.Replace(valid, `"timeout":1`, `"timeout":0`, 1),
		strings.Replace(valid, `"timeout":1`, `"timeout":300001`, 1),
		strings.Replace(valid, `"timeout":1`, `"timeout":null`, 1),
		strings.Replace(valid, `"one"`, `""`, 1),
		strings.Replace(valid, `"one"`, `"`+strings.Repeat("x", 129)+`"`, 1),
		strings.Replace(valid, `"status"`, `"unknown"`, 1),
		strings.Replace(valid, `"status"`, `"remove"`, 1),
		strings.Replace(valid, `"timeout":1`, `"timeout":1,"other":true`, 1),
		strings.Replace(valid, `"timeout":1`, `"timeout":1,"serverID":null`, 1),
		strings.Replace(valid, `"timeout":1`, `"timeout":1,"ServerID":null`, 1),
		strings.Replace(valid, `"timeout":1`, `"timeout":1,"expectedTerm":0`, 1),
		strings.Replace(valid, `"timeout":1`, `"timeout":1,"address":""`, 1),
	} {
		if _, err := parseMaintenanceRequest([]byte(line)); err == nil {
			t.Fatalf("accepted invalid input %q", line)
		}
	}
}

type maintenanceTestController struct{ calls atomic.Int32 }

func (c *maintenanceTestController) RecoveryControl(_ context.Context, r raft.RecoveryRequest) (raft.RecoveryResult, error) {
	c.calls.Add(1)
	return raft.RecoveryResult{RequestID: r.RequestID, Outcome: "success"}, nil
}

type maintenanceTestReader struct {
	io.Reader
	closes atomic.Int32
}

func (r *maintenanceTestReader) Close() error { r.closes.Add(1); return nil }

func TestMaintenanceLines(t *testing.T) {
	defer leaktest.CheckTimeout(t, 3*time.Second)()
	for _, mode := range []string{"eof", "limit", "parse"} {
		t.Run(mode, func(t *testing.T) {
			input := `{"operation":"status","requestID":"one","timeout":10}` + "\n"
			if mode == "limit" {
				input = strings.Repeat("x", maintenanceLineLimit+10)
			}
			if mode == "parse" {
				input = "{bad}\n" + input
			}
			reader := &maintenanceTestReader{Reader: strings.NewReader(input)}
			var output bytes.Buffer
			control := new(maintenanceTestController)
			err := maintenanceLines(context.Background(), reader, &output, control)
			if (err != nil) != (mode == "limit") || reader.closes.Load() != 1 {
				t.Fatalf("mode=%s err=%v closes=%d", mode, err, reader.closes.Load())
			}
			if mode != "limit" && control.calls.Load() != 1 {
				t.Fatal("invalid operation dispatch")
			}
			if !strings.Contains(output.String(), `"outcome"`) {
				t.Fatalf("missing JSON result: %s", output.String())
			}
		})
	}
	reader, writer := io.Pipe()
	defer writer.Close()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- maintenanceLines(ctx, reader, io.Discard, new(maintenanceTestController)) }()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("stdin reader leaked after cancellation")
	}
}

func seedMaintenanceSource(t *testing.T, dir string) {
	t.Helper()
	cfg := raft.Configuration{ConfigServers: []raft.ConfigServer{{ID: 0, Address: "source", Suffrage: raft.Voter}}}
	ss, err := store.NewFileSnapshot(dir, 2)
	if err != nil {
		t.Fatal(err)
	}
	sink, err := ss.Create(4, 1, 0, cfg)
	if err != nil {
		t.Fatal(err)
	}
	ds := kvservice.NewDataStore()
	ds.Put("existing", "confirmed")
	data, err := ds.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	store.NewFileStorage(dir).StoreState(contract.StateWrite{Mode: contract.ReplaceLog,
		State:   contract.PersistentState{CurrentTerm: 1, VotedFor: -1, LastSnapshotIndex: 4, LastSnapshotTerm: 1, SnapshotID: sink.ID(), SnapshotConfigIndex: 0, SnapshotConfiguration: cfg},
		Entries: []contract.LogEntry{{Index: 5, Term: 1, Type: contract.LogNoop}}})
}

func TestMaintenanceCLI(t *testing.T) {
	binary := buildAtomicNode(t)
	for _, mode := range []string{"seal", "eof", "empty", "corrupt", "pprof", "upgrade", "identity"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			dataDir := filepath.Join(dir, "data")
			if mode != "empty" {
				seedMaintenanceSource(t, dataDir)
			}
			httpAddr, rpcAddr := freeTCPAddr(t), freeTCPAddr(t)
			args := []string{"-maintenance-stdin", "-number=0", "-data-dir=" + dataDir, "-rpc-addr=" + rpcAddr, "-http-addr=" + httpAddr, "-peers=2=127.0.0.1:1", "-stats-output=true", "-trace-cm-log-file=" + filepath.Join(dir, "cm.trace"), "-trace-kv-log-file=" + filepath.Join(dir, "kv.trace")}
			switch mode {
			case "pprof":
				args = append(args, "-pprof-addr="+freeTCPAddr(t))
			case "upgrade":
				args = append(args, "-upgrade-storage")
			case "identity":
				args = append(args, "-number=-1")
			}
			var corrupt []byte
			if mode == "corrupt" {
				var err error
				corrupt, err = os.ReadFile(filepath.Join(dataDir, "log.dat"))
				if err != nil {
					t.Fatal(err)
				}
				corrupt[len(corrupt)-1] ^= 0xff
				if err := os.WriteFile(filepath.Join(dataDir, "log.dat"), corrupt, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			proc := exec.CommandContext(ctx, binary, args...)
			proc.Dir = dir
			if mode != "seal" && mode != "eof" {
				output, err := proc.CombinedOutput()
				if err == nil {
					t.Fatalf("invalid startup accepted: %s", output)
				}
				if ctx.Err() != nil {
					t.Fatalf("startup rejection timed out: %s", output)
				}
				assertNoListener(t, httpAddr)
				assertNoListener(t, rpcAddr)
				if mode == "corrupt" {
					got, err := os.ReadFile(filepath.Join(dataDir, "log.dat"))
					if err != nil || !bytes.Equal(got, corrupt) {
						t.Fatal("rejection changed corrupt evidence")
					}
				}
				return
			}
			stdin, err := proc.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			stdout, err := proc.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			var stderr traceStderr
			proc.Stderr = &stderr
			if err := proc.Start(); err != nil {
				t.Fatal(err)
			}
			done := waitForProcess(t, proc)
			scanner := bufio.NewScanner(stdout)
			scanner.Buffer(make([]byte, 4096), 1<<20)
			encoder := json.NewEncoder(stdin)
			call := func(request map[string]any) raft.RecoveryResult {
				t.Helper()
				if err := encoder.Encode(request); err != nil {
					t.Fatalf("stdin: %v %s", err, stderr.String())
				}
				if !scanner.Scan() {
					t.Fatalf("stdout: %v %s", scanner.Err(), stderr.String())
				}
				var result raft.RecoveryResult
				if err := json.Unmarshal(scanner.Bytes(), &result); err != nil {
					t.Fatalf("non-JSON stdout: %q %s", scanner.Text(), stderr.String())
				}
				t.Logf("maintenance response: %s", scanner.Text())
				return result
			}
			var status raft.RecoveryStatus
			for {
				result := call(map[string]any{"operation": "status", "requestID": "status", "timeout": 2000})
				status = result.Status
				if result.Outcome == "success" && status.Role == "Leader" && status.CommitIndex > 5 && status.LatestIndex == status.CommittedIndex {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			assertNoListener(t, httpAddr)
			if mode == "seal" {
				request := map[string]any{"operation": "add-nonvoter", "requestID": "add", "timeout": 3000, "expectedTerm": status.Term, "expectedConfigIndex": status.CommittedIndex, "serverID": 2, "address": "127.0.0.1:1"}
				added := call(request)
				if added.Outcome != "success" || added.Index == nil || *added.Index != added.Status.CommittedIndex {
					t.Fatalf("membership not committed: %+v", added)
				}
				if stale := call(request); stale.Outcome != "error" {
					t.Fatal("stale request accepted")
				}
				delete(request, "address")
				request["operation"] = "seal-source"
				request["requestID"] = "seal"
				request["expectedConfigIndex"] = added.Status.CommittedIndex
				sealed := call(request)
				if sealed.Outcome != "success" || sealed.Status.Role != "Dead" || sealed.ManifestPath == "" {
					t.Fatalf("seal failed: %+v stderr=%s", sealed, stderr.String())
				}
				raw, err := os.ReadFile(sealed.ManifestPath)
				if err != nil {
					t.Fatal(err)
				}
				var manifest raft.RecoveryManifest
				if err := json.Unmarshal(raw, &manifest); err != nil {
					t.Fatal(err)
				}
				if manifest.ProgramRevision == "unknown" || len(manifest.ProgramRevision) != 40 || manifest.Source.Snapshot == nil {
					t.Fatalf("invalid provenance: %+v", manifest)
				}
			}
			if err := stdin.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("exit: %v %s", err, stderr.String())
				}
			case <-ctx.Done():
				t.Fatal("maintenance did not exit")
			}
			assertNoListener(t, rpcAddr)
			assertNoListener(t, httpAddr)
		})
	}
}
