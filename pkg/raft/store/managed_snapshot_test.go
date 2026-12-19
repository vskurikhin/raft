package store

import (
	"bytes"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

func requireSnapshot(t *testing.T, s contract.SnapshotStore, id string, want []byte) {
	t.Helper()
	meta, r, err := s.Open(id)
	if err != nil {
		t.Fatalf("Open %s: %v", id, err)
	}
	got, readErr := io.ReadAll(r)
	closeErr := r.Close()
	if readErr != nil || closeErr != nil || !bytes.Equal(got, want) || meta.Size != int64(len(want)) {
		t.Fatalf("snapshot %s: bytes=%q meta=%+v read=%v close=%v", id, got, meta, readErr, closeErr)
	}
}

func managedWrite(t *testing.T, s contract.SnapshotStore, index int) string {
	t.Helper()
	sink, err := s.Create(index, 1, index, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = sink.Write([]byte("state")); err != nil {
		t.Fatal(err)
	}
	if err = sink.Close(); err != nil {
		t.Fatal(err)
	}
	return sink.ID()
}

func TestManagedSnapshotRetention(t *testing.T) {
	for _, kind := range []string{"file-1", "file-2", "memory"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			var s contract.ManagedSnapshotStore
			retain := 1
			if kind == "memory" {
				s = NewInmemSnapshot()
			} else {
				if kind == "file-2" {
					retain = 2
				}
				f, err := NewFileSnapshot(t.TempDir(), retain)
				if err != nil {
					t.Fatal(err)
				}
				s = f
			}
			if err := s.EnableManagedRetention(); err != nil {
				t.Fatal(err)
			}
			active := managedWrite(t, s, 1)
			ids := []string{active}
			for i := 2; i <= 4; i++ {
				ids = append(ids, managedWrite(t, s, i))
				requireSnapshot(t, s, active, []byte("state"))
			}
			list, err := s.List()
			if err != nil || len(list) != 4 {
				t.Fatalf("before reap: %v %v", list, err)
			}
			_, reader, err := s.Open(ids[1])
			if err != nil {
				t.Fatal(err)
			}
			pending, err := s.Create(5, 1, 5, testConfig())
			if err != nil {
				t.Fatal(err)
			}
			if _, r, err := s.Open(pending.ID()); err == nil {
				_ = r.Close()
				t.Fatal("pending snapshot is visible")
			}
			if err := s.ReapSnapshots("absent"); err == nil {
				t.Fatal("missing active ID accepted")
			}
			if err := s.ReapSnapshots(active); err != nil {
				t.Fatal(err)
			}
			requireSnapshot(t, s, active, []byte("state"))
			list, err = s.List()
			if err != nil || len(list) != retain {
				t.Fatalf("after reap: %v %v", list, err)
			}
			if retain == 2 && list[0].ID != ids[3] {
				t.Fatal("retention did not keep the newest inactive snapshot")
			}
			data, err := io.ReadAll(reader)
			if err != nil || string(data) != "state" {
				t.Fatalf("reader after reap: %q %v", data, err)
			}
			if err := reader.Close(); err != nil {
				t.Fatal(err)
			}
			if err := pending.Cancel(); err != nil {
				t.Fatal(err)
			}
			requireSnapshot(t, s, active, []byte("state"))
			newest := managedWrite(t, s, 6)
			if err := s.ReapSnapshots(""); err != nil {
				t.Fatal(err)
			}
			requireSnapshot(t, s, newest, []byte("state"))
		})
	}
}

func TestManagedSnapshotConcurrentSinks(t *testing.T) {
	for _, kind := range []string{"file", "memory"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			var s contract.ManagedSnapshotStore
			if kind == "file" {
				f, err := NewFileSnapshot(t.TempDir(), 1)
				if err != nil {
					t.Fatal(err)
				}
				s = f
			} else {
				s = NewInmemSnapshot()
			}
			if err := s.EnableManagedRetention(); err != nil {
				t.Fatal(err)
			}
			const count = 12
			sinks := make([]contract.SnapshotSink, count)
			var wg sync.WaitGroup
			for i := range sinks {
				wg.Go(func() {
					sink, err := s.Create(1, 1, 1, testConfig())
					if err != nil {
						t.Error(err)
						return
					}
					sinks[i] = sink
				})
			}
			wg.Wait()
			ids := make(map[string]bool)
			for _, sink := range sinks {
				if sink == nil {
					t.Fatal("missing sink")
				}
				if ids[sink.ID()] {
					t.Fatal("duplicate ID")
				}
				ids[sink.ID()] = true
			}
			for i, sink := range sinks {
				wg.Go(func() {
					if i%2 == 0 {
						if err := sink.Cancel(); err != nil {
							t.Error(err)
						}
					} else {
						if _, err := sink.Write([]byte("state")); err != nil {
							t.Error(err)
						}
						if err := sink.Close(); err != nil {
							t.Error(err)
						}
					}
				})
			}
			wg.Wait()
			list, err := s.List()
			if err != nil || len(list) != count/2 {
				t.Fatalf("published %d: %v", len(list), err)
			}
			for i, sink := range sinks {
				if i%2 != 0 {
					requireSnapshot(t, s, sink.ID(), []byte("state"))
					if _, err := sink.Write([]byte("overwrite")); err == nil {
						t.Fatal("closed sink writable")
					}
				}
			}
		})
	}
}

func TestManagedSnapshotImmutableMetadata(t *testing.T) {
	s := NewInmemSnapshot()
	if err := s.EnableManagedRetention(); err != nil {
		t.Fatal(err)
	}
	cfg := testConfig()
	sink, err := s.Create(1, 1, 1, cfg)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConfigServers[0].Address = "changed"
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	metas, err := s.List()
	if err != nil {
		t.Fatal(err)
	}
	metas[0].Configuration.ConfigServers[0].Address = "also changed"
	meta, r, err := s.Open(sink.ID())
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if meta.Configuration.ConfigServers[0].Address != "node1" {
		t.Fatal("metadata alias")
	}
}

func TestFileSnapshotFinalNameCollision(t *testing.T) {
	s, err := NewFileSnapshot(t.TempDir(), 2)
	if err != nil {
		t.Fatal(err)
	}
	fixed := time.UnixMilli(1234)
	a, err := s.createAt(1, 1, 1, testConfig(), fixed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Write([]byte("old")); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.createAt(1, 1, 1, testConfig(), fixed); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("collision: %v", err)
	}
	requireSnapshot(t, s, a.ID(), []byte("old"))
}

func TestManagedSnapshotEnableBeforeCreate(t *testing.T) {
	f, err := NewFileSnapshot(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []contract.ManagedSnapshotStore{f, NewInmemSnapshot()} {
		sink, err := s.Create(1, 1, 1, testConfig())
		if err != nil {
			t.Fatal(err)
		}
		if err := s.EnableManagedRetention(); err == nil {
			t.Fatal("late enable accepted")
		}
		if err := sink.Cancel(); err != nil {
			t.Fatal(err)
		}
	}
}

// TestFileSnapshotOperationErrors поочерёдно имитирует сбои файловых
// операций во временном каталоге. Последующие вызовы Close и Cancel должны
// возвращать первую ошибку, а прежний снимок должен оставаться доступным.
func TestFileSnapshotOperationErrors(t *testing.T) {
	for _, phase := range []string{"write", "short-write", "sync-state", "close-state", "create-meta", "write-meta", "sync-meta", "close-meta", "sync-tmp", "rename", "sync-parent", "remove", "cancel-sync"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			base := defaultSnapshotFileOps()
			ops := base
			injected := errors.New("injected snapshot failure")
			armed := false
			names := make(map[snapshotFile]string)
			closes := make(map[snapshotFile]int)
			ops.create = func(path string) (snapshotFile, error) {
				if armed && phase == "create-meta" && filepath.Base(path) == _metaFileName {
					return nil, injected
				}
				f, e := base.create(path)
				if e == nil {
					names[f] = filepath.Base(path)
				}
				return f, e
			}
			ops.open = func(path string) (snapshotFile, error) {
				f, e := base.open(path)
				if e == nil {
					names[f] = filepath.Base(path)
				}
				return f, e
			}
			ops.write = func(f snapshotFile, p []byte) (int, error) {
				if armed && ((names[f] == _stateFileName && (phase == "write" || phase == "short-write")) || (names[f] == _metaFileName && phase == "write-meta")) {
					if phase == "short-write" {
						return 0, nil
					}
					return 0, injected
				}
				return base.write(f, p)
			}
			ops.syncFile = func(f snapshotFile) error {
				if armed && ((phase == "sync-state" && names[f] == _stateFileName) || (phase == "sync-meta" && names[f] == _metaFileName)) {
					return injected
				}
				return base.syncFile(f)
			}
			ops.closeFile = func(f snapshotFile) error {
				closes[f]++
				if closes[f] != 1 {
					t.Errorf("duplicate physical close: %s", names[f])
				}
				err := base.closeFile(f)
				if armed && ((phase == "close-state" && names[f] == _stateFileName) || (phase == "close-meta" && names[f] == _metaFileName)) {
					return errors.Join(injected, err)
				}
				return err
			}
			ops.rename = func(a, b string) error {
				if armed && phase == "rename" {
					return injected
				}
				return base.rename(a, b)
			}
			ops.syncDir = func(path string) error {
				if armed && ((phase == "sync-tmp" && filepath.Ext(path) == _tmpSuffix) || ((phase == "sync-parent" || phase == "cancel-sync") && filepath.Base(path) == _snapshotsSubdir)) {
					return injected
				}
				return base.syncDir(path)
			}
			ops.removeAll = func(path string) error {
				if armed && phase == "remove" {
					return injected
				}
				return base.removeAll(path)
			}
			s, err := newFileSnapshot(t.TempDir(), 1, ops)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.EnableManagedRetention(); err != nil {
				t.Fatal(err)
			}
			old := managedWrite(t, s, 1)
			sink, err := s.Create(2, 1, 2, testConfig())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := sink.Write([]byte("new")); err != nil {
				t.Fatal(err)
			}
			armed = true
			var first error
			if phase == "remove" || phase == "cancel-sync" {
				first = sink.Cancel()
			} else {
				first = sink.Close()
			}
			want := injected
			if phase == "short-write" {
				want = io.ErrShortWrite
			}
			if !errors.Is(first, want) {
				t.Fatalf("first error %v, want %v", first, want)
			}
			if !errors.Is(sink.Close(), want) {
				t.Fatal("Close lost first error")
			}
			if !errors.Is(sink.Cancel(), want) {
				t.Fatal("Cancel lost first error")
			}
			armed = false
			requireSnapshot(t, s, old, []byte("state"))
			if phase == "sync-parent" {
				requireSnapshot(t, s, sink.ID(), []byte("new"))
			}
			for f, name := range names {
				if closes[f] != 1 {
					t.Fatalf("unclosed handle %s", name)
				}
			}
		})
	}
}

func TestFileSnapshotReapErrorSticky(t *testing.T) {
	for _, phase := range []string{"remove", "partial-remove", "sync"} {
		t.Run(phase, func(t *testing.T) {
			base := defaultSnapshotFileOps()
			ops := base
			armed := false
			failure := errors.New("reap failed")
			ops.removeAll = func(path string) error {
				if armed && phase == "remove" {
					return failure
				}
				if armed && phase == "partial-remove" {
					return errors.Join(failure, base.remove(filepath.Join(path, _metaFileName)))
				}
				return base.removeAll(path)
			}
			ops.syncDir = func(path string) error {
				if armed && phase == "sync" {
					return failure
				}
				return base.syncDir(path)
			}
			s, err := newFileSnapshot(t.TempDir(), 1, ops)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.EnableManagedRetention(); err != nil {
				t.Fatal(err)
			}
			managedWrite(t, s, 1)
			active := managedWrite(t, s, 2)
			armed = true
			if err := s.ReapSnapshots(active); !errors.Is(err, failure) {
				t.Fatalf("reap %v", err)
			}
			armed = false
			if err := s.ReapSnapshots(active); !errors.Is(err, failure) {
				t.Fatalf("lost reap error: %v", err)
			}
			requireSnapshot(t, s, active, []byte("state"))
		})
	}
}

func TestFileSnapshotPendingOpenRejected(t *testing.T) {
	s, err := NewFileSnapshot(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	sink, err := s.Create(1, 1, 1, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{sink.ID(), sink.ID() + _tmpSuffix, "../" + sink.ID()} {
		if _, r, err := s.Open(id); err == nil {
			_ = r.Close()
			t.Fatalf("opened unpublished ID %q", id)
		}
	}
	if err := sink.Cancel(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(s.path, sink.ID()+_tmpSuffix)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("cancel path: %v", err)
	}
}
