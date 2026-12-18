package store

import (
	"bytes"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

const transitionDir = "/data/nested"

type snapshotTransition struct {
	medium                    *snapshotMedium
	store                     *FileSnapshot
	wal                       *FileStorage
	old, next                 contract.PersistentState
	boundary                  bool
	renamed, synced, returned bool
}

func transitionWAL(t *testing.T, m *snapshotMedium) *FileStorage {
	t.Helper()
	w := newFileStorage(transitionDir, transitionWrite(m), transitionRead(m))
	var err error
	w.parents, err = storageParents(transitionDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.loadAll(); err != nil {
		t.Fatal(err)
	}
	return w
}

func newSnapshotTransition(t *testing.T, boundary bool) *snapshotTransition {
	t.Helper()
	m := &snapshotTransition{medium: newSnapshotMedium(), boundary: boundary}
	m.store = mediumStore(t, m.medium, 1)
	m.wal = transitionWAL(t, m.medium)
	m.old = cleanupPublish(t, m.store, 4)
	m.old.CurrentTerm, m.old.VotedFor = 2, 1
	m.wal.StoreState(contract.StateWrite{State: m.old, Mode: contract.ReplaceLog, Entries: cleanupSuffix(4)})
	// Неактивный снимок новее будущей выбранной границы. Он достижим после
	// остановки между подготовкой снимка и сохранением ссылки в журнале.
	cleanupPublish(t, m.store, 10)
	// Незавершённый объект сохраняется как tmp и также не может стать основой.
	pending, err := m.store.createAt(12, 1, 0, testConfig(), time.UnixMilli(12))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pending.Write(cleanupPrefix(12)); err != nil {
		t.Fatal(err)
	}
	if err := m.medium.syncDir(m.store.path); err != nil {
		t.Fatal(err)
	}
	m.next = m.old
	m.next.LastSnapshotIndex, m.next.SnapshotID = 8, snapshotName(1, 8, 8)
	m.medium.events = nil
	return m
}

func (m *snapshotTransition) nextLog() []contract.LogEntry {
	index := 8
	if m.boundary {
		index--
	}
	return cleanupSuffix(index)
}

func (m *snapshotTransition) publish(t *testing.T) {
	t.Helper()
	state := cleanupPublish(t, m.store, 8)
	if state.SnapshotID != m.next.SnapshotID {
		t.Fatal("unexpected snapshot ID")
	}
	m.medium.emit("before:compaction:memory")
	entries := m.nextLog()
	m.medium.emit("after:compaction:memory")
	m.wal.StoreState(contract.StateWrite{State: m.next, Mode: contract.ReplaceLog, Entries: entries})
	m.returned = true
	m.medium.emit("after:StoreState:success")
	if err := m.store.ReapSnapshots(m.next.SnapshotID); err != nil {
		t.Fatal(err)
	}
}

func (m *snapshotTransition) observe(event string) {
	if strings.HasPrefix(event, "after:replace:") {
		m.renamed = true
	}
	if event == "after:syncDir:"+transitionDir && m.renamed {
		m.synced = true
	}
}

func (m *snapshotTransition) recover(t *testing.T, want contract.PersistentState, entries []contract.LogEntry) {
	t.Helper()
	m.wal = transitionWAL(t, m.medium)
	m.store = mediumStore(t, m.medium, 1)
	assertTransitionBasis(t, m.wal, m.store, want, entries)
}

func assertTransitionBasis(t *testing.T, wal contract.AtomicStorage, snaps contract.SnapshotStore, want contract.PersistentState, wantLog []contract.LogEntry) {
	t.Helper()
	got, entries, err := wal.LoadState()
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("X state mismatch: got=%+v want=%+v error=%v", got, want, err)
	}
	requireSameEntries(t, entries, wantLog)
	meta, r, err := snaps.Open(got.SnapshotID)
	if err != nil {
		t.Fatalf("selected snapshot unavailable: %v", err)
	}
	data, readErr := io.ReadAll(r)
	closeErr := r.Close()
	if readErr != nil || closeErr != nil || meta.ID != got.SnapshotID || meta.Index != got.LastSnapshotIndex ||
		meta.Term != got.LastSnapshotTerm || meta.ConfigIndex != got.SnapshotConfigIndex ||
		!reflect.DeepEqual(meta.Configuration, got.SnapshotConfiguration) || !bytes.Equal(data, cleanupPrefix(meta.Index)) {
		t.Fatalf("selected snapshot mismatch: meta=%+v read=%v close=%v", meta, readErr, closeErr)
	}
	next := meta.Index + 1
	for _, entry := range entries {
		if entry.Index == meta.Index && entry.Term == meta.Term {
			continue
		}
		if entry.Index != next {
			t.Fatalf("suffix gap: got=%d want=%d", entry.Index, next)
		}
		data = append(data, entry.Data...)
		next++
	}
	if !bytes.Equal(data, cleanupPrefix(12)) {
		t.Fatal("snapshot/config/suffix lost complete history")
	}
}

func TestSnapshotTransitionPowerLoss(t *testing.T) {
	for _, boundary := range []bool{false, true} {
		trace := newSnapshotTransition(t, boundary)
		trace.publish(t)
		for point, event := range trace.medium.events {
			for choice := 0; choice < 4; choice++ {
				t.Run(fmt.Sprintf("boundary=%t/names=%d/%03d", boundary, choice, point), func(t *testing.T) {
					m := newSnapshotTransition(t, boundary)
					seen := 0
					m.medium.hook = func(current string) {
						m.observe(current)
						if seen == point {
							if current != event {
								t.Fatalf("event mismatch: %s != %s", current, event)
							}
							panic(snapshotCrash{})
						}
						seen++
					}
					if !crashDuring(func() { m.publish(t) }) {
						t.Fatal("crash point not reached")
					}
					want, entries := m.old, cleanupSuffix(4)
					if m.synced || m.renamed && choice&2 != 0 {
						want, entries = m.next, m.nextLog()
					}
					if m.returned && want.SnapshotID != m.next.SnapshotID {
						t.Fatal("acknowledged WAL rolled back")
					}
					evidence := transitionEvidence(t, m, event, point, choice, want, entries)
					transitionCrash(m.medium, choice&1 != 0, choice&2 != 0)
					evidence.capture("first-crash", m.medium)
					m.recover(t, want, entries)
					evidence.capture("first-recovery", m.medium)
					transitionCrash(m.medium, choice&1 == 0, choice&2 == 0)
					evidence.capture("second-crash", m.medium)
					m.recover(t, want, entries)
					evidence.finish(t, m, want, entries)
				})
			}
		}
	}
}

// transitionStartup готовит модель к повторному запуску после сбоя
// и возвращает ожидаемое состояние и записи журнала. В трёх сценариях
// сбой происходит после подготовки снимка, после его выбора или сразу
// после замены файла журнала.
//
// В двух других сценариях StoreState добавляет пакет State без изменения
// записей журнала. Сбой происходит перед синхронизацией файла. Если пакет
// сохранился целиком, ожидается новое состояние. Если не хватает последнего
// байта, остаётся прежнее состояние, а при последующем вызове LoadState
// журнал переписывается с новым базовым пакетом Base.
func transitionStartup(t *testing.T, scenario string) (*snapshotTransition, contract.PersistentState, []contract.LogEntry) {
	t.Helper()
	m := newSnapshotTransition(t, false)
	want, entries := m.old, cleanupSuffix(4)
	if scenario != "prepared" {
		if scenario == "selected-rename" {
			m.medium.hook = func(event string) {
				if strings.HasPrefix(event, "after:replace:") {
					panic(snapshotCrash{})
				}
			}
			if !crashDuring(func() { m.publish(t) }) {
				t.Fatal("WAL rename crash not reached")
			}
		} else {
			m.publish(t)
		}
		want, entries = m.next, m.nextLog()
	}
	if scenario == "short-tail" || scenario == "complete-tail" {
		next := want
		next.CurrentTerm, next.VotedFor = 3, -1
		m.medium.hook = func(event string) {
			if event == "before:syncFile:"+transitionDir+"/log.dat" {
				panic(snapshotCrash{})
			}
		}
		if !crashDuring(func() { m.wal.StoreState(contract.StateWrite{State: next, Mode: contract.KeepLog}) }) {
			t.Fatal("append crash not reached")
		}
		id, err := m.medium.resolve(transitionDir + "/log.dat")
		if err != nil {
			t.Fatal(err)
		}
		n := m.medium.nodes[id]
		keep := len(n.data)
		if scenario == "short-tail" {
			keep--
		} else {
			want = next
		}
		n.durableData = bytes.Clone(n.data[:keep])
	}
	transitionCrash(m.medium, true, true)
	m.medium.events = nil
	return m, want, entries
}

func TestSnapshotTransitionRepeatedStartup(t *testing.T) {
	for _, scenario := range []string{"prepared", "selected", "selected-rename", "short-tail", "complete-tail"} {
		trace, want, entries := transitionStartup(t, scenario)
		trace.recover(t, want, entries)
		for point, event := range trace.medium.events {
			for choice := 0; choice < 4; choice++ {
				t.Run(fmt.Sprintf("%s/names=%d/%03d", scenario, choice, point), func(t *testing.T) {
					m, state, log := transitionStartup(t, scenario)
					seen := 0
					m.medium.hook = func(current string) {
						if seen == point {
							if current != event {
								t.Fatalf("startup event mismatch: %s != %s", current, event)
							}
							panic(snapshotCrash{})
						}
						seen++
					}
					if !crashDuring(func() { m.recover(t, state, log) }) {
						t.Fatal("startup crash not reached")
					}
					evidence := transitionEvidence(t, m, event, point, choice, state, log)
					transitionCrash(m.medium, choice&1 != 0, choice&2 != 0)
					evidence.capture("interrupted-startup", m.medium)
					m.recover(t, state, log)
					transitionCrash(m.medium, false, false)
					evidence.capture("third-crash", m.medium)
					m.recover(t, state, log)
					evidence.finish(t, m, state, log)
				})
			}
		}
	}
}
