package raft

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

type fatalSnapshotStorage struct {
	AtomicStorage
	fail bool
}

func (s *fatalSnapshotStorage) StoreState(w StateWrite) LogWriteResult {
	if s.fail && w.State.LastSnapshotIndex == 12 {
		log.Fatal("injected snapshot WAL failure")
	}
	return s.AtomicStorage.StoreState(w)
}

type fatalSnapshotReader struct{ io.ReadCloser }

func (r *fatalSnapshotReader) Close() error {
	fmt.Println("restore reader closed once")
	return errors.Join(r.ReadCloser.Close(), errors.New("injected snapshot reader close failure"))
}

type fatalSnapshotStore struct {
	*store.FileSnapshot
	fail bool
}

func (s *fatalSnapshotStore) Open(id string) (*SnapshotMeta, io.ReadCloser, error) {
	meta, r, err := s.FileSnapshot.Open(id)
	if err == nil && s.fail && meta.Index == 12 {
		return meta, &fatalSnapshotReader{ReadCloser: r}, nil
	}
	return meta, r, err
}

type fatalSnapshotFSM struct {
	FSM
	fail  bool
	calls int
}

func (f *fatalSnapshotFSM) Restore(r io.ReadCloser) error {
	f.calls++
	if f.fail && f.calls == 2 {
		return errors.New("injected snapshot Restore failure")
	}
	return f.FSM.Restore(r)
}

func TestSnapshotSetFatalTCP(t *testing.T) {
	if mode := os.Getenv("RAFT_SNAPSHOT_SET_FATAL"); mode != "" {
		dir := os.Getenv("RAFT_SNAPSHOT_SET_FATAL_DIR")
		if dir == "" {
			t.Fatal("missing temporary data directory")
		}
		backend := store.NewFileStorage(dir)
		files, err := store.NewFileSnapshot(dir, 2)
		if err != nil {
			t.Fatal(err)
		}
		seedSnapshotSet(t, backend, files, 10, installSnapshotRequestData(t, map[string]string{}))
		storage := &fatalSnapshotStorage{AtomicStorage: backend, fail: mode == "wal"}
		snaps := &fatalSnapshotStore{FileSnapshot: files, fail: mode == "close"}
		server, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{}, 2)
		if err != nil {
			t.Fatal(err)
		}
		ready := make(chan any)
		newAtomicTestCM(t, 1, []int{0}, server, storage, &fatalSnapshotFSM{FSM: newSnapshotTestFSM(), fail: mode == "restore"}, ready, snaps)
		client, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{}, 2)
		if err != nil {
			t.Fatal(err)
		}
		client.Connect(1, string(server.LocalAddr()))
		data := installSnapshotRequestData(t, map[string]string{"new": "value"})
		req := installSnapshotRequest(0, 12, 2, data)
		reply, err := client.InstallSnapshot(1, *req, bytes.NewReader(data))
		if err == nil && reply.Success {
			fmt.Println("UNEXPECTED_SUCCESS")
		}
		t.Fatalf("fatal Install returned: %+v %v", reply, err)
	}
	for _, mode := range []string{"wal", "restore", "close"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestSnapshotSetFatalTCP$", "-test.v")
			cmd.Env = append(os.Environ(), "RAFT_SNAPSHOT_SET_FATAL="+mode, "RAFT_SNAPSHOT_SET_FATAL_DIR="+dir)
			var output bytes.Buffer
			cmd.Stdout = &output
			cmd.Stderr = &output
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			var err error
			select {
			case err = <-done:
			case <-time.After(10 * time.Second):
				_ = cmd.Process.Kill()
				<-done
				t.Fatal("fatal child hung")
			}
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(output.String(), "injected snapshot") || strings.Contains(output.String(), "UNEXPECTED_SUCCESS") {
				t.Fatalf("exit=%v output=%s", err, &output)
			}
			state, _, err := store.NewFileStorage(dir).LoadState()
			if err != nil {
				t.Fatal(err)
			}
			want := 12
			if mode == "wal" {
				want = 10
			}
			if state.LastSnapshotIndex != want {
				t.Fatalf("durable index=%d want=%d", state.LastSnapshotIndex, want)
			}
			if mode == "close" && strings.Count(output.String(), "restore reader closed once") != 1 {
				t.Fatal("reader Close was repeated")
			}
			t.Logf("child=%s rc=%d durableSnapshot=%d output=%s", mode, exit.ExitCode(), state.LastSnapshotIndex, &output)
			if artifacts := os.Getenv("RAFT_SNAPSHOT_SET_ARTIFACTS"); artifacts != "" {
				for name, data := range map[string][]byte{"fatal-" + mode + ".log": output.Bytes(), "fatal-" + mode + ".rc": []byte("1\n")} {
					if err := os.WriteFile(filepath.Join(artifacts, name), data, 0600); err != nil {
						t.Fatal(err)
					}
				}
			}
		})
	}
}
