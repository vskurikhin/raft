package raft

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

func TestSnapshotCleanupLegacyStartup(t *testing.T) {
	const marker = "RAFT_TEST_RESIDUAL_LEGACY_DIR"
	if dir := os.Getenv(marker); dir != "" {
		snaps, err := store.NewFileSnapshot(dir, 1)
		if err != nil {
			t.Fatal(err)
		}
		seen := 0
		fsm := &restoreProbeFSM{restore: func(r io.ReadCloser) error {
			seen++
			data, err := io.ReadAll(r)
			if !bytes.Equal(data, []byte("retained state")) {
				t.Errorf("wrong restored state: %q", data)
			}
			return err
		}}
		ready := make(chan any)
		transport := transp.NewInmemTransport("residual-legacy")
		cm := newLegacyTestCM(t, 1, []int{2, 99}, transport, store.NewFileStorage(dir), fsm, ready, snaps)
		close(ready)
		cm.Stop()
		transport.Close()
		if seen != 1 {
			t.Fatalf("Restore calls=%d", seen)
		}
		sink, err := snaps.Create(11, 2, 0, restoreMeta().Configuration)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sink.Write([]byte("retained state")); err != nil {
			t.Fatal(err)
		}
		if err := sink.Close(); err != nil {
			t.Fatal(err)
		}
		list, err := snaps.List()
		if err != nil || len(list) != 1 || list[0].ID != sink.ID() {
			t.Fatalf("next publication: %v %v", list, err)
		}
		t.Log("legacy startup restored exact state; next publication succeeded")
		return
	}
	dir := t.TempDir()
	backend := store.NewFileStorage(dir)
	backend.Set("currentTerm", gobEncode(t, 2))
	backend.Set("votedFor", gobEncode(t, -1))
	backend.Set("lastSnapshotIndex", gobEncode(t, 10))
	backend.Set("lastSnapshotTerm", gobEncode(t, 2))
	backend.RewriteLog([]LogEntry{{Index: 11, Term: 2, Type: LogNoop}})
	snaps, err := store.NewFileSnapshot(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	sink, err := snaps.Create(10, 2, 0, restoreMeta().Configuration)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write([]byte("retained state")); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	residual := filepath.Join(dir, "snapshots", "1-2-2")
	if err := os.Mkdir(residual, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(residual, "state.bin"), []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSnapshotCleanupLegacyStartup$", "-test.v")
	cmd.Env = append(os.Environ(), marker+"="+dir)
	output, err := cmd.CombinedOutput()
	t.Logf("legacy child output:\n%s", output)
	if err != nil {
		t.Fatalf("legacy child: %v context=%v", err, ctx.Err())
	}
	if _, err := os.Stat(residual); !os.IsNotExist(err) {
		t.Fatalf("residual still present: %v", err)
	}
}

func TestSnapshotCleanupAtomicMissingMetadata(t *testing.T) {
	for _, mode := range []string{"missing", "corrupt"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			backend := store.NewFileStorage(dir)
			snaps, err := store.NewFileSnapshot(dir, 1)
			if err != nil {
				t.Fatal(err)
			}
			active := seedSnapshotSet(t, backend, snaps, 10, []byte("active"))
			orphan, err := snaps.Create(20, 2, 0, active.Configuration)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := orphan.Write([]byte("orphan")); err != nil {
				t.Fatal(err)
			}
			if err := orphan.Close(); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, "snapshots", active.ID, "meta.dat")
			// Защитная проверка внешней порчи: обычная очистка не удаляет активный объект.
			if mode == "missing" {
				err = os.Remove(path)
			} else {
				err = os.WriteFile(path, []byte("corrupt"), 0600)
			}
			if err != nil {
				t.Fatal(err)
			}
			walPath := filepath.Join(dir, "log.dat")
			before, err := os.ReadFile(walPath)
			if err != nil {
				t.Fatal(err)
			}
			restarted, err := store.NewFileSnapshot(dir, 1)
			if err != nil {
				t.Fatal(err)
			}
			cm := newAtomicStorageCM(store.NewFileStorage(dir))
			cm.snapshotStore = restarted
			cm.fsm = &restoreProbeFSM{restore: func(io.ReadCloser) error { t.Error("invalid basis reached Restore"); return nil }}
			if err := cm.initStorage(true); err == nil {
				t.Fatal("startup accepted missing active metadata")
			}
			if err := restarted.ReapSnapshots(active.ID); err == nil {
				t.Fatal("cleanup accepted invalid active metadata")
			}
			after, err := os.ReadFile(walPath)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, after) {
				t.Fatal("startup or cleanup changed WAL")
			}
			for _, id := range []string{active.ID, orphan.ID()} {
				if _, err := os.Stat(filepath.Join(dir, "snapshots", id)); err != nil {
					t.Fatalf("recovery basis removed: %v", err)
				}
			}
		})
	}
}
