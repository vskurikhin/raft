package store

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

type cleanupModel struct {
	snapshots *snapshotMedium
	journal   *journalMedium
	store     *FileSnapshot
	wal       *FileStorage
	old, next contract.PersistentState
	retain    int
}

func cleanupPrefix(index int) []byte {
	var b strings.Builder
	for i := 0; i <= index; i++ {
		fmt.Fprintf(&b, "command-%d\n", i)
	}
	return []byte(b.String())
}

func cleanupSuffix(index int) []contract.LogEntry {
	var entries []contract.LogEntry
	for i := index + 1; i <= 12; i++ {
		entries = append(entries, contract.LogEntry{Index: i, Term: 1, Type: contract.LogCommand,
			Data: []byte(fmt.Sprintf("command-%d\n", i))})
	}
	return entries
}

func cleanupPublish(t *testing.T, s *FileSnapshot, index int) contract.PersistentState {
	t.Helper()
	sink, err := s.createAt(index, 1, 0, testConfig(), time.UnixMilli(int64(index)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write(cleanupPrefix(index)); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	// Повторное завершение и Cancel опубликованного объекта не удаляют его.
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	if err := sink.Cancel(); err != nil {
		t.Fatal(err)
	}
	return contract.PersistentState{CurrentTerm: 1, VotedFor: -1, LastSnapshotIndex: index,
		LastSnapshotTerm: 1, SnapshotID: sink.ID(), SnapshotConfigIndex: 0, SnapshotConfiguration: testConfig()}
}

func newCleanupModel(t *testing.T, retain int, configure ...func(*snapshotFileOps)) *cleanupModel {
	t.Helper()
	m := &cleanupModel{snapshots: newSnapshotMedium(), journal: newJournalMedium(), retain: retain}
	ops := m.snapshots.ops()
	for _, configureOps := range configure {
		configureOps(&ops)
	}
	var err error
	m.store, err = newFileSnapshot("/data/nested", retain, ops)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.store.EnableManagedRetention(); err != nil {
		t.Fatal(err)
	}
	m.wal = openAtomicMedium(t, m.journal)
	m.old = cleanupPublish(t, m.store, 4)
	m.wal.StoreState(contract.StateWrite{State: m.old, Mode: contract.ReplaceLog, Entries: cleanupSuffix(4)})
	for _, index := range []int{6, 8, 10} {
		m.next = cleanupPublish(t, m.store, index)
		assertCleanupBasis(t, m.wal, m.store, m.old)
	}
	return m
}

func (m *cleanupModel) selectNew() {
	m.wal.StoreState(contract.StateWrite{State: m.next, Mode: contract.ReplaceLog, Entries: cleanupSuffix(10)})
}

func (m *cleanupModel) restart(t *testing.T, persistNames bool) {
	t.Helper()
	m.snapshots.crash(persistNames)
	m.journal.crash()
	restartRecoveryMedium(m.journal)
	m.wal = openAtomicMedium(t, m.journal)
	m.store = mediumStore(t, m.snapshots, m.retain)
}

func assertCleanupBasis(t *testing.T, wal contract.AtomicStorage, snapshots contract.SnapshotStore, want contract.PersistentState) {
	t.Helper()
	state, entries, err := wal.LoadState()
	if err != nil || !reflect.DeepEqual(state, want) {
		t.Fatalf("persistent reference: got=%+v want=%+v error=%v", state, want, err)
	}
	requireSameEntries(t, entries, cleanupSuffix(want.LastSnapshotIndex))
	meta, reader, err := snapshots.Open(state.SnapshotID)
	if err != nil {
		t.Fatalf("active snapshot unavailable: %v", err)
	}
	data, readErr := io.ReadAll(reader)
	closeErr := reader.Close()
	if readErr != nil || closeErr != nil || meta.Index != state.LastSnapshotIndex || meta.Term != state.LastSnapshotTerm ||
		meta.ConfigIndex != state.SnapshotConfigIndex || !reflect.DeepEqual(meta.Configuration, state.SnapshotConfiguration) {
		t.Fatalf("snapshot mismatch: meta=%+v state=%+v read=%v close=%v", meta, state, readErr, closeErr)
	}
	if !bytes.Equal(data, cleanupPrefix(meta.Index)) {
		t.Fatalf("snapshot prefix mismatch at %d", meta.Index)
	}
	for i, entry := range entries {
		if entry.Index != meta.Index+1+i {
			t.Fatalf("suffix gap at %d", entry.Index)
		}
		data = append(data, entry.Data...)
	}
	if !bytes.Equal(data, cleanupPrefix(12)) {
		t.Fatal("snapshot and suffix do not reconstruct the complete history")
	}
}

func TestSnapshotCleanupPreparedWALBasis(t *testing.T) {
	for _, retain := range []int{1, 2} {
		for _, persist := range []bool{false, true} {
			t.Run(fmt.Sprintf("retain=%d/names=%t", retain, persist), func(t *testing.T) {
				m := newCleanupModel(t, retain)
				list, err := m.store.List()
				if err != nil || len(list) != 4 || list[0].ID == m.old.SnapshotID {
					t.Fatalf("prepared snapshots: %+v error=%v", list, err)
				}
				m.restart(t, persist)
				assertCleanupBasis(t, m.wal, m.store, m.old)
				if err := m.store.ReapSnapshots(m.old.SnapshotID); err != nil {
					t.Fatal(err)
				}
				list, err = m.store.List()
				if err != nil || len(list) != retain || retain == 2 && list[0].ID != m.next.SnapshotID {
					t.Fatalf("retention policy: %+v error=%v", list, err)
				}
				m.restart(t, !persist)
				assertCleanupBasis(t, m.wal, m.store, m.old)
				t.Logf("prepared=3 retain=%d selected=%s boundary=4 suffix=5..12 history=0..12 recovered twice", retain, m.old.SnapshotID)
			})
		}
	}
}

func cleanupMutation(event string) bool {
	return strings.Contains(event, ":remove:") || strings.Contains(event, ":removeAll:") ||
		strings.Contains(event, ":syncDir:")
}

func TestSnapshotCleanupSelectedWALCrashMatrix(t *testing.T) {
	for _, retain := range []int{1, 2} {
		trace := newCleanupModel(t, retain)
		trace.selectNew()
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
				t.Run(fmt.Sprintf("retain=%d/names=%t/%03d-%s", retain, persist, point, event), func(t *testing.T) {
					m := newCleanupModel(t, retain)
					m.selectNew()
					assertCleanupBasis(t, m.wal, m.store, m.next)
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
						t.Fatal("cleanup crash point not reached")
					}
					// Сбой допускает сохранение каждого уже выполненного удаления;
					// активный набор проверяется по WAL, а не числу каталогов.
					m.restart(t, persist)
					assertCleanupBasis(t, m.wal, m.store, m.next)
					if !bytes.Equal(m.journal.durableLog("/data"), walBytes) {
						t.Fatal("cleanup changed the selected WAL")
					}
					cleanupErr := m.store.ReapSnapshots(m.next.SnapshotID)
					if cleanupErr != nil {
						t.Fatalf("unexpected residual cleanup error: %v", cleanupErr)
					}
					assertCleanupRetention(t, m)
					m.restart(t, !persist)
					assertCleanupBasis(t, m.wal, m.store, m.next)
					assertCleanupRetention(t, m)
					t.Logf("point=%s names=%t WAL=%s boundary=10 suffix=11..12 history=0..12 second_crash=true residual_cleanup=%v journal_ops=%v",
						event, persist, m.next.SnapshotID, cleanupErr, m.journal.trace)
				})
			}
		}
	}
}

func assertCleanupRetention(t *testing.T, m *cleanupModel) {
	t.Helper()
	list, err := m.store.List()
	if err != nil || len(list) != m.retain {
		t.Fatalf("retained snapshots: count=%d want=%d error=%v", len(list), m.retain, err)
	}
	entries, err := m.store.ops.readDir(m.store.path)
	if err != nil || len(entries) != m.retain {
		t.Fatalf("residual snapshot directories: count=%d want=%d error=%v", len(entries), m.retain, err)
	}
}

func TestSnapshotCleanupErrorsPreserveSelectedWAL(t *testing.T) {
	for _, phase := range []string{"remove", "partial-meta", "partial-state", "sync", "partial-and-sync"} {
		t.Run(phase, func(t *testing.T) {
			armed := false
			removeErr := errors.New("injected snapshot removal failure")
			syncErr := errors.New("injected snapshot directory sync failure")
			m := newCleanupModel(t, 1, func(ops *snapshotFileOps) {
				original := *ops
				ops.removeAll = func(path string) error {
					if !armed || phase == "sync" {
						return original.removeAll(path)
					}
					if phase == "remove" {
						return removeErr
					}
					name := _metaFileName
					if phase == "partial-state" {
						name = _stateFileName
					}
					return errors.Join(removeErr, original.remove(filepath.Join(path, name)))
				}
				ops.syncDir = func(path string) error {
					if armed && (phase == "sync" || phase == "partial-and-sync") {
						return syncErr
					}
					return original.syncDir(path)
				}
			})
			m.selectNew()
			walBytes := bytes.Clone(m.journal.durableLog("/data"))
			armed = true
			err := m.store.ReapSnapshots(m.next.SnapshotID)
			if phase != "sync" && !errors.Is(err, removeErr) || (phase == "sync" || phase == "partial-and-sync") && !errors.Is(err, syncErr) {
				t.Fatalf("cleanup error lost: %v", err)
			}
			assertCleanupBasis(t, m.wal, m.store, m.next)
			operations := len(m.snapshots.events)
			armed = false
			if again := m.store.ReapSnapshots(m.next.SnapshotID); again != err || len(m.snapshots.events) != operations {
				t.Fatal("failed cleanup resumed or lost its original error")
			}
			for _, persist := range []bool{true, false} {
				m.restart(t, persist)
				assertCleanupBasis(t, m.wal, m.store, m.next)
				if !bytes.Equal(m.journal.durableLog("/data"), walBytes) {
					t.Fatal("cleanup rolled back the WAL")
				}
			}
			t.Logf("phase=%s error=%v selected=%s suffix=11..12 history=0..12 recovered twice", phase, err, m.next.SnapshotID)
		})
	}
}
