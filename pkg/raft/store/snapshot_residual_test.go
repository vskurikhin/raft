package store

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

func TestSnapshotCleanupResidualDirectories(t *testing.T) {
	for _, managed := range []bool{false, true} {
		name := "legacy"
		if managed {
			name = "managed"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			s, err := NewFileSnapshot(dir, 1)
			if err != nil {
				t.Fatal(err)
			}
			if managed {
				if err := s.EnableManagedRetention(); err != nil {
					t.Fatal(err)
				}
			}
			active := managedWrite(t, s, 10)
			for _, id := range []string{"1-2-2", "1-3-3", "1-4-4.tmp"} {
				path := filepath.Join(s.path, id)
				if err := os.Mkdir(path, 0700); err != nil {
					t.Fatal(err)
				}
				if id == "1-2-2" {
					if err := os.WriteFile(filepath.Join(path, _stateFileName), []byte("old"), 0600); err != nil {
						t.Fatal(err)
					}
				}
			}
			s, err = NewFileSnapshot(dir, 1)
			if err != nil {
				t.Fatal(err)
			}
			list, err := s.List()
			if err != nil || len(list) != 1 || list[0].ID != active {
				t.Fatalf("List: %v %v", list, err)
			}
			for _, id := range []string{"1-2-2", "1-3-3"} {
				if _, err := os.Stat(filepath.Join(s.path, id)); err != nil {
					t.Fatalf("List removed residual: %v", err)
				}
			}
			if managed {
				if err := s.EnableManagedRetention(); err != nil {
					t.Fatal(err)
				}
				if err := s.ReapSnapshots(active); err != nil {
					t.Fatal(err)
				}
				requireSnapshot(t, s, active, []byte("state"))
			}
			next := managedWrite(t, s, 20)
			if managed {
				if err := s.ReapSnapshots(next); err != nil {
					t.Fatal(err)
				}
			}
			for _, id := range []string{active, "1-2-2", "1-3-3"} {
				if _, err := os.Stat(filepath.Join(s.path, id)); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("residual %s: %v", id, err)
				}
			}
			if _, err := os.Stat(filepath.Join(s.path, "1-4-4.tmp")); err != nil {
				t.Fatalf("pending directory changed: %v", err)
			}
			restarted, err := NewFileSnapshot(dir, 1)
			if err != nil {
				t.Fatal(err)
			}
			requireSnapshot(t, restarted, next, []byte("state"))
		})
	}
}

func TestSnapshotCleanupInvalidActivePreservesDirectories(t *testing.T) {
	for _, mode := range []string{"missing", "corrupt"} {
		t.Run(mode, func(t *testing.T) {
			s, err := NewFileSnapshot(t.TempDir(), 1)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.EnableManagedRetention(); err != nil {
				t.Fatal(err)
			}
			active := managedWrite(t, s, 10)
			other := managedWrite(t, s, 20)
			path := filepath.Join(s.path, active, _metaFileName)
			// Потеря метаданных активного объекта исключена порядком публикации;
			// здесь проверяется отказ при внешнем повреждении носителя.
			if mode == "missing" {
				err = os.Remove(path)
			} else {
				err = os.WriteFile(path, []byte("corrupt"), 0600)
			}
			if err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadDir(s.path)
			if err != nil {
				t.Fatal(err)
			}
			if _, reader, err := s.Open(active); err == nil {
				if err := reader.Close(); err != nil {
					t.Fatal(err)
				}
				t.Fatal("invalid active snapshot opened")
			}
			if err := s.ReapSnapshots(active); err == nil {
				t.Fatal("invalid active snapshot accepted")
			}
			after, err := os.ReadDir(s.path)
			if err != nil {
				t.Fatal(err)
			}
			names := func(entries []os.DirEntry) []string {
				var result []string
				for _, e := range entries {
					result = append(result, e.Name())
				}
				return result
			}
			if !reflect.DeepEqual(names(before), names(after)) {
				t.Fatal("cleanup removed a possible recovery basis")
			}
			requireSnapshot(t, s, other, []byte("state"))
		})
	}
}

type snapshotReadFailure struct {
	snapshotFile
	err error
}

func (f *snapshotReadFailure) Read([]byte) (int, error) { return 0, f.err }

func TestSnapshotCleanupInventoryErrors(t *testing.T) {
	for _, phase := range []string{"open", "read", "close", "readDir"} {
		t.Run(phase, func(t *testing.T) {
			base := defaultSnapshotFileOps()
			ops := base
			armed := false
			failure := fs.ErrPermission
			if phase == "read" || phase == "close" {
				failure = fs.ErrNotExist
			}
			ops.open = func(path string) (snapshotFile, error) {
				if armed && phase == "open" {
					return nil, failure
				}
				f, err := base.open(path)
				if err == nil && armed && phase == "read" {
					return &snapshotReadFailure{f, failure}, nil
				}
				return f, err
			}
			ops.closeFile = func(f snapshotFile) error {
				err := base.closeFile(f)
				if armed && phase == "close" {
					return errors.Join(err, failure)
				}
				return err
			}
			ops.readDir = func(path string) ([]fs.DirEntry, error) {
				if armed && phase == "readDir" {
					return nil, failure
				}
				return base.readDir(path)
			}
			s, err := newFileSnapshot(t.TempDir(), 1, ops)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.EnableManagedRetention(); err != nil {
				t.Fatal(err)
			}
			active := managedWrite(t, s, 10)
			armed = true
			if _, err := s.List(); !errors.Is(err, failure) {
				t.Fatalf("List hid %s error: %v", phase, err)
			}
			first := s.ReapSnapshots(active)
			if !errors.Is(first, failure) {
				t.Fatalf("Reap hid %s error: %v", phase, first)
			}
			armed = false
			if err := s.ReapSnapshots(active); err != first {
				t.Fatalf("original error not retained: %v", err)
			}
			requireSnapshot(t, s, active, []byte("state"))
		})
	}
}

func residualCleanupModel(t *testing.T, retain int) *cleanupModel {
	t.Helper()
	m := newCleanupModel(t, retain)
	m.selectNew()
	m.snapshots.hook = func(event string) {
		if strings.HasPrefix(event, "after:remove:") && strings.HasSuffix(event, "/meta.dat") {
			panic(snapshotCrash{})
		}
	}
	if !crashDuring(func() {
		if err := m.store.ReapSnapshots(m.next.SnapshotID); err != nil {
			t.Fatal(err)
		}
	}) {
		t.Fatal("partial deletion not reached")
	}
	m.restart(t, true)
	assertCleanupBasis(t, m.wal, m.store, m.next)
	return m
}

func TestSnapshotCleanupResidualRepeatedCrash(t *testing.T) {
	for _, retain := range []int{1, 2} {
		trace := residualCleanupModel(t, retain)
		trace.snapshots.events = nil
		if err := trace.store.ReapSnapshots(trace.next.SnapshotID); err != nil {
			t.Fatal(err)
		}
		var events []string
		for _, event := range trace.snapshots.events {
			if cleanupMutation(event) {
				events = append(events, event)
			}
		}
		for point, event := range events {
			for _, persist := range []bool{false, true} {
				t.Run(fmt.Sprintf("retain=%d/point=%d/names=%t", retain, point, persist), func(t *testing.T) {
					m := residualCleanupModel(t, retain)
					walBytes := bytes.Clone(m.journal.durableLog("/data"))
					seen := 0
					m.snapshots.hook = func(current string) {
						if !cleanupMutation(current) {
							return
						}
						if seen == point {
							if current != event {
								t.Fatalf("event mismatch: %s != %s", current, event)
							}
							panic(snapshotCrash{})
						}
						seen++
					}
					if !crashDuring(func() {
						if err := m.store.ReapSnapshots(m.next.SnapshotID); err != nil {
							t.Fatal(err)
						}
					}) {
						t.Fatal("second crash point not reached")
					}
					m.restart(t, persist)
					assertCleanupBasis(t, m.wal, m.store, m.next)
					if err := m.store.ReapSnapshots(m.next.SnapshotID); err != nil {
						t.Fatal(err)
					}
					assertCleanupRetention(t, m)
					if !bytes.Equal(walBytes, m.journal.durableLog("/data")) {
						t.Fatal("cleanup changed WAL")
					}
					m.next = cleanupPublish(t, m.store, 11)
					m.wal.StoreState(contract.StateWrite{State: m.next, Mode: contract.ReplaceLog, Entries: cleanupSuffix(11)})
					if err := m.store.ReapSnapshots(m.next.SnapshotID); err != nil {
						t.Fatal(err)
					}
					m.restart(t, !persist)
					assertCleanupBasis(t, m.wal, m.store, m.next)
					assertCleanupRetention(t, m)
					t.Logf("second_crash=%s names=%t residual_cleanup=nil next_publication=11 history=0..12", event, persist)
				})
			}
		}
	}
}
