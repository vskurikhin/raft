package store

import (
	"bytes"
	"fmt"
	"io"
	"io/fs"
	"strings"
	"testing"
	"time"
)

func mediumStore(t *testing.T, m *snapshotMedium, retain int) *FileSnapshot {
	t.Helper()
	s, err := newFileSnapshot("/data/nested", retain, m.ops())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.EnableManagedRetention(); err != nil {
		t.Fatal(err)
	}
	return s
}

func mediumPublish(t *testing.T, s *FileSnapshot, index int) string {
	t.Helper()
	sink, err := s.createAt(index, 1, index, testConfig(), time.UnixMilli(int64(index)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write([]byte(fmt.Sprintf("state-%d", index))); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	return sink.ID()
}

func crashDuring(fn func()) (crashed bool) {
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(snapshotCrash); !ok {
				panic(r)
			}
			crashed = true
		}
	}()
	fn()
	return false
}

// TestFileSnapshotModelPublicationCrashes моделирует сбои при публикации
// снимка. Прежний снимок должен оставаться доступным. Если новый снимок
// виден, он должен читаться целиком. После синхронизации родительского
// каталога новый снимок должен быть виден. Все доступные после первого
// сбоя снимки должны оставаться доступными и после второго.
func TestFileSnapshotModelPublicationCrashes(t *testing.T) {
	trace := newSnapshotMedium()
	s := mediumStore(t, trace, 1)
	mediumPublish(t, s, 1)
	trace.events = nil
	mediumPublish(t, s, 2)
	events := append([]string(nil), trace.events...)
	for _, persist := range []bool{false, true} {
		for point, event := range events {
			t.Run(fmt.Sprintf("persist=%v/%03d-%s", persist, point, event), func(t *testing.T) {
				m := newSnapshotMedium()
				store := mediumStore(t, m, 1)
				old := mediumPublish(t, store, 1)
				seen := 0
				m.hook = func(string) {
					if seen == point {
						panic(snapshotCrash{})
					}
					seen++
				}
				if !crashDuring(func() { mediumPublish(t, store, 2) }) {
					t.Fatal("crash point was not reached")
				}
				m.crash(persist)
				reopened := mediumStore(t, m, 1)
				requireSnapshot(t, reopened, old, []byte("state-1"))
				newID := snapshotName(1, 2, 2)
				_, r, err := reopened.Open(newID)
				newVisible := err == nil
				if newVisible {
					b, e := io.ReadAll(r)
					ce := r.Close()
					if e != nil || ce != nil || !bytes.Equal(b, []byte("state-2")) {
						t.Fatalf("partial published object: %q %v %v", b, e, ce)
					}
				}
				if strings.HasPrefix(event, "after:syncDir:/data/nested/snapshots") && !strings.HasSuffix(event, ".tmp") && !newVisible {
					t.Fatal("acknowledged publication lost")
				}
				m.crash(!persist)
				reopened = mediumStore(t, m, 1)
				requireSnapshot(t, reopened, old, []byte("state-1"))
				if newVisible {
					requireSnapshot(t, reopened, newID, []byte("state-2"))
				}
				t.Logf("model publication boundary=%s first_name_outcome=%v old snapshot recovered across two crashes", event, persist)
			})
		}
	}
}

// TestFileSnapshotModelPreparedRetention проверяет, что активный снимок
// остаётся доступным после публикации более новых снимков, сбоя, очистки
// и повторного сбоя. После ReapSnapshots число снимков в List должно
// соответствовать заданному пределу в один или два снимка.
func TestFileSnapshotModelPreparedRetention(t *testing.T) {
	for _, retain := range []int{1, 2} {
		t.Run(fmt.Sprint(retain), func(t *testing.T) {
			m := newSnapshotMedium()
			s := mediumStore(t, m, retain)
			active := mediumPublish(t, s, 1)
			for i := 2; i <= 4; i++ {
				mediumPublish(t, s, i)
				requireSnapshot(t, s, active, []byte("state-1"))
			}
			m.crash(false)
			s = mediumStore(t, m, retain)
			requireSnapshot(t, s, active, []byte("state-1"))
			if err := s.ReapSnapshots(active); err != nil {
				t.Fatal(err)
			}
			list, err := s.List()
			if err != nil || len(list) != retain {
				t.Fatalf("retained %d: %v", len(list), err)
			}
			m.crash(true)
			s = mediumStore(t, m, retain)
			requireSnapshot(t, s, active, []byte("state-1"))
		})
	}
}

func TestFileSnapshotModelReapCrashes(t *testing.T) {
	trace := newSnapshotMedium()
	s := mediumStore(t, trace, 1)
	mediumPublish(t, s, 1)
	active := mediumPublish(t, s, 2)
	trace.events = nil
	if err := s.ReapSnapshots(active); err != nil {
		t.Fatal(err)
	}
	events := append([]string(nil), trace.events...)
	for _, persist := range []bool{false, true} {
		for point, event := range events {
			t.Run(fmt.Sprintf("persist=%v/%03d-%s", persist, point, event), func(t *testing.T) {
				m := newSnapshotMedium()
				store := mediumStore(t, m, 1)
				mediumPublish(t, store, 1)
				id := mediumPublish(t, store, 2)
				seen := 0
				m.hook = func(string) {
					if seen == point {
						panic(snapshotCrash{})
					}
					seen++
				}
				if !crashDuring(func() {
					if err := store.ReapSnapshots(id); err != nil {
						t.Fatal(err)
					}
				}) {
					t.Fatal("crash point was not reached")
				}
				m.crash(persist)
				store = mediumStore(t, m, 1)
				requireSnapshot(t, store, id, []byte("state-2"))
				m.crash(!persist)
				store = mediumStore(t, m, 1)
				requireSnapshot(t, store, id, []byte("state-2"))
				t.Logf("model reap boundary=%s first_name_outcome=%v active object recovered across two crashes", event, persist)
			})
		}
	}
}

func TestSnapshotMediumSeparatesDataAndNames(t *testing.T) {
	m := newSnapshotMedium()
	ops := m.ops()
	if err := ops.mkdirAll("/data", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := ops.syncDir("/"); err != nil {
		t.Fatal(err)
	}
	f, err := ops.create("/data/unlinked")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ops.write(f, []byte("durable inode")); err != nil {
		t.Fatal(err)
	}
	if err := ops.syncFile(f); err != nil {
		t.Fatal(err)
	}
	m.crash(false)
	if _, err := ops.open("/data/unlinked"); err != fs.ErrNotExist {
		t.Fatalf("file sync persisted name: %v", err)
	}
	if _, err := f.Read(make([]byte, 1)); err != fs.ErrClosed {
		t.Fatalf("old handle survived: %v", err)
	}
	f, err = ops.create("/data/name-only")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ops.write(f, []byte("volatile bytes")); err != nil {
		t.Fatal(err)
	}
	if err := ops.syncDir("/data"); err != nil {
		t.Fatal(err)
	}
	m.crash(false)
	f, err = ops.open("/data/name-only")
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(f)
	if err != nil || len(b) != 0 {
		t.Fatalf("directory sync persisted data: %q %v", b, err)
	}
	if err := ops.closeFile(f); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotMediumPartialRemoval(t *testing.T) {
	for _, persist := range []bool{false, true} {
		t.Run(fmt.Sprint(persist), func(t *testing.T) {
			m := newSnapshotMedium()
			s := mediumStore(t, m, 1)
			old := mediumPublish(t, s, 1)
			active := mediumPublish(t, s, 2)
			m.hook = func(event string) {
				if strings.HasPrefix(event, "after:remove:") && strings.HasSuffix(event, "/"+_metaFileName) {
					panic(snapshotCrash{})
				}
			}
			if !crashDuring(func() {
				if err := s.ReapSnapshots(active); err != nil {
					t.Fatal(err)
				}
			}) {
				t.Fatal("partial removal was not reached")
			}
			if _, err := m.resolve(s.path + "/" + old + "/" + _stateFileName); err != nil {
				t.Fatal("removal was atomic instead of partial")
			}
			m.crash(persist)
			s = mediumStore(t, m, 1)
			requireSnapshot(t, s, active, []byte("state-2"))
			if !persist {
				requireSnapshot(t, s, old, []byte("state-1"))
			}
		})
	}
}
