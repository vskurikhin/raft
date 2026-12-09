package kvservice

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

type failingKVSnapshotReader struct {
	io.ReadCloser
	mode   string
	closes *atomic.Int32
}

func (r *failingKVSnapshotReader) Read(p []byte) (int, error) {
	if r.mode == "read" || r.mode == "both" {
		return 0, errors.New("injected KV snapshot read failure")
	}
	return r.ReadCloser.Read(p)
}

func (r *failingKVSnapshotReader) Close() error {
	fmt.Printf("physical KV snapshot Close=%d\n", r.closes.Add(1))
	err := r.ReadCloser.Close()
	if r.mode == "close" || r.mode == "both" {
		return errors.Join(err, errors.New("injected KV snapshot close failure"))
	}
	return err
}

type failingKVSnapshotStore struct {
	*store.FileSnapshot
	mode   string
	closes atomic.Int32
}

func (s *failingKVSnapshotStore) Open(id string) (*raft.SnapshotMeta, io.ReadCloser, error) {
	meta, r, err := s.FileSnapshot.Open(id)
	if err != nil {
		return nil, nil, err
	}
	return meta, &failingKVSnapshotReader{ReadCloser: r, mode: s.mode, closes: &s.closes}, nil
}

func runKVSnapshotRestore(t *testing.T, dir string, atomicProfile, startup bool, mode string) {
	t.Helper()
	backend := store.NewFileStorage(dir)
	files, err := store.NewFileSnapshot(dir, 2)
	if err != nil {
		t.Fatal(err)
	}
	snaps := &failingKVSnapshotStore{FileSnapshot: files, mode: mode}
	if atomicProfile {
		if err := snaps.EnableManagedRetention(); err != nil {
			t.Fatal(err)
		}
	}
	source := NewDataStore()
	source.Put("restored", "value")
	data, err := source.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	cfg := raft.Configuration{ConfigServers: []raft.ConfigServer{
		{ID: 0, Address: "0", Suffrage: raft.Voter},
		{ID: 1, Address: "1", Suffrage: raft.Voter},
	}}
	if startup {
		sink, err := files.Create(12, 2, 0, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sink.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := sink.Close(); err != nil {
			t.Fatal(err)
		}
		if atomicProfile {
			backend.StoreState(raft.StateWrite{Mode: raft.ReplaceLog, State: raft.PersistentState{CurrentTerm: 2, VotedFor: -1, LastSnapshotIndex: 12, LastSnapshotTerm: 2, SnapshotID: sink.ID(), SnapshotConfigIndex: 0, SnapshotConfiguration: cfg}})
		} else {
			for key, value := range map[string]int{"currentTerm": 2, "votedFor": -1, "lastSnapshotIndex": 12, "lastSnapshotTerm": 2} {
				var b bytes.Buffer
				if err := gob.NewEncoder(&b).Encode(value); err != nil {
					t.Fatal(err)
				}
				backend.Set(key, b.Bytes())
			}
			backend.RewriteLog(nil)
		}
	}
	local, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{}, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	sender, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{}, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer sender.Close()
	sender.Connect(0, string(local.LocalAddr()))
	ready := make(chan any)
	config := &Config{Config: raft.Config{ServerID: 0, PeerIds: []int{1}, Storage: backend, SnapshotStore: snaps, Transport: local, RequireAtomicStorage: atomicProfile, DisableStatsOutput: true}}
	var kv *KVService
	if atomicProfile {
		kv = newAtomicKVTest(t, config, ready)
	} else {
		kv = New(config, ready)
	}
	defer func() {
		close(ready)
		if err := kv.Shutdown(); err != nil {
			t.Error(err)
		}
	}()
	if !startup {
		configData, err := raft.EncodeConfiguration(cfg)
		if err != nil {
			t.Fatal(err)
		}
		reply, err := sender.InstallSnapshot(0, raft.InstallSnapshotRequest{RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersion, ServerID: 1}, Term: 2, LeaderID: 1, LastLogIndex: 12, LastLogTerm: 2, ConfigIndex: 0, Configuration: configData, DataSize: int64(len(data))}, bytes.NewReader(data))
		if err != nil || !reply.Success {
			t.Fatalf("Install failed: %+v %v", reply, err)
		}
	}
	if mode != "" {
		t.Fatal("UNEXPECTED_SUCCESS")
	}
	if value, ok := kv.ds.Get("restored"); !ok || value != "value" {
		t.Fatalf("restored value=%q found=%t", value, ok)
	}
	if snaps.closes.Load() != 1 {
		t.Fatalf("physical Close calls=%d", snaps.closes.Load())
	}
}

func TestKVFileSnapshotRestoreFailures(t *testing.T) {
	if mode := os.Getenv("RAFT_KV_RESTORE_FAILURE"); mode != "" {
		dir := os.Getenv("RAFT_KV_RESTORE_DIR")
		if dir == "" {
			t.Fatal("missing temporary directory")
		}
		runKVSnapshotRestore(t, dir, os.Getenv("RAFT_KV_RESTORE_ATOMIC") == "true", os.Getenv("RAFT_KV_RESTORE_STARTUP") == "true", mode)
		return
	}
	for _, atomicProfile := range []bool{false, true} {
		for _, startup := range []bool{false, true} {
			for _, mode := range []string{"", "read", "close", "both"} {
				t.Run(fmt.Sprintf("atomic=%t/startup=%t/failure=%s", atomicProfile, startup, mode), func(t *testing.T) {
					dir := t.TempDir()
					if mode == "" {
						runKVSnapshotRestore(t, dir, atomicProfile, startup, mode)
						return
					}
					ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
					defer cancel()
					cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestKVFileSnapshotRestoreFailures$", "-test.v")
					cmd.Env = append(os.Environ(), "RAFT_KV_RESTORE_FAILURE="+mode, "RAFT_KV_RESTORE_DIR="+dir, fmt.Sprintf("RAFT_KV_RESTORE_ATOMIC=%t", atomicProfile), fmt.Sprintf("RAFT_KV_RESTORE_STARTUP=%t", startup))
					output, err := cmd.CombinedOutput()
					var exit *exec.ExitError
					if !errors.As(err, &exit) || exit.ExitCode() != 1 || strings.Contains(string(output), "UNEXPECTED_SUCCESS") || strings.Count(string(output), "physical KV snapshot Close=1") != 1 || strings.Contains(string(output), "Close=2") {
						t.Fatalf("unexpected child exit=%v output=%s", err, output)
					}
					for _, failure := range []string{"read", "close"} {
						if (mode == failure || mode == "both") && !strings.Contains(string(output), "injected KV snapshot "+failure+" failure") {
							t.Fatalf("lost %s error: %s", failure, output)
						}
					}
					if atomicProfile {
						state, _, err := store.NewFileStorage(dir).LoadState()
						if err != nil || state.LastSnapshotIndex != 12 || state.SnapshotID == "" {
							t.Fatalf("fatal Restore lost selected WAL: %+v %v", state, err)
						}
					}
					if root := os.Getenv("RAFT_SNAPSHOT_CRASH_ARTIFACTS"); root != "" {
						path := filepath.Join(root, t.Name())
						if err := os.MkdirAll(path, 0o700); err != nil {
							t.Fatal(err)
						}
						if err := os.WriteFile(filepath.Join(path, "child.log"), output, 0o600); err != nil {
							t.Fatal(err)
						}
						if err := os.WriteFile(filepath.Join(path, "child.rc"), []byte("1\n"), 0o600); err != nil {
							t.Fatal(err)
						}
						if err := os.CopyFS(filepath.Join(path, "files"), os.DirFS(dir)); err != nil {
							t.Fatal(err)
						}
					}
					t.Logf("atomic=%t startup=%t failure=%s child_rc=1 close=1 output=%s", atomicProfile, startup, mode, output)
				})
			}
		}
	}
}
