package store

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// Граница снимка уже зафиксирована; запись 3 ещё не зафиксирована.
// Объект снимка подготовлен до записи журнала и не меняется в этих проверках.
func recoverySnapshotState() (contract.PersistentState, []contract.LogEntry) {
	state := contract.PersistentState{
		CurrentTerm: 3, VotedFor: 2, LastSnapshotIndex: 1, LastSnapshotTerm: 1,
		SnapshotID: "prepared-1", SnapshotConfigIndex: 0,
		SnapshotConfiguration: contract.Configuration{ConfigServers: []contract.ConfigServer{
			{ID: 1, Address: "node1", Suffrage: contract.Voter},
			{ID: 2, Address: "node2", Suffrage: contract.Voter},
		}},
	}
	entries := []contract.LogEntry{
		{Index: 2, Term: 2, Type: contract.LogCommand, Data: []byte("committed")},
		{Index: 3, Term: 3, Type: contract.LogCommand, Data: []byte("uncommitted")},
	}
	return state, entries
}

func recoveryStoreState(fs *FileStorage, write contract.StateWrite) (contract.LogWriteResult, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.storeStateLocked(write)
}

func restartRecoveryMedium(m *journalMedium) {
	m.crashed = false
	m.crashOp = ""
	m.fired = false
	m.retainUnsynced = 0
}

func recoveryPacket(t *testing.T, kind byte, state contract.PersistentState, entries []contract.LogEntry) []byte {
	t.Helper()
	encoded, err := encodeLogEntries(entries)
	if err != nil {
		t.Fatal(err)
	}
	packet, err := encodeAtomicPacket(kind, state, encoded)
	if err != nil {
		t.Fatal(err)
	}
	return packet
}

// logRecoveryChoice выводит исходное состояние и журнал (X0),
// их новые значения (X1) и ожидаемый результат восстановления.
// Тест задаёт эти данные независимо от декодера и загрузчика журнала.
func logRecoveryChoice(t *testing.T, point string, success bool, old, next, got contract.PersistentState, oldLog, nextLog, gotLog []contract.LogEntry) {
	t.Helper()
	t.Logf("point=%s persistence_success=%t external_reply=not_applicable X0=(%+v,%+v) X1=(%+v,%+v) recovered=(%+v,%+v)", point, success, old, oldLog, next, nextLog, got, gotLog)
}

func TestAtomicRecoverySnapshotPrefixes(t *testing.T) {
	old, entries := recoverySnapshotState()
	next := old
	next.CurrentTerm, next.VotedFor = 4, 1
	for _, kind := range []byte{atomicAppend, atomicState} {
		extra := []contract.LogEntry{{Index: 4, Term: 4, Type: contract.LogCommand, Data: []byte{0, 1, 2}}}
		mode, from := contract.ReplaceSuffix, 4
		if kind == atomicState {
			extra, mode, from = nil, contract.KeepLog, 0
		}
		packet := recoveryPacket(t, kind, next, extra)
		for keep := 0; keep <= len(packet); keep++ {
			t.Run(fmt.Sprintf("kind%d/prefix%d", kind, keep), func(t *testing.T) {
				m := newJournalMedium()
				m.seedLog("/data", atomicBaseFile(t, old, entries))
				fs := openAtomicMedium(t, m)
				assertAtomicState(t, fs, old, entries)
				m.crashOp, m.retainUnsynced = "syncFile", keep
				result, err := recoveryStoreState(fs, contract.StateWrite{State: next, Mode: mode, FromIndex: from, Entries: extra})
				if !errors.Is(err, errPowerLoss) || result.Writes != 0 || !reflect.DeepEqual(fs.state, old) {
					t.Fatalf("failed write result=%+v error=%v cached=%+v", result, err, fs.state)
				}
				restartRecoveryMedium(m)
				want, wantLog := old, entries
				if keep == len(packet) {
					want, wantLog = next, append(slices.Clone(entries), extra...)
				}
				reopened := openAtomicMedium(t, m)
				assertAtomicState(t, reopened, want, wantLog)
				logRecoveryChoice(t, t.Name(), false, old, next, want, entries, append(slices.Clone(entries), extra...), wantLog)
				m.crash()
				restartRecoveryMedium(m)
				assertAtomicState(t, openAtomicMedium(t, m), want, wantLog)
			})
		}
	}
}

func TestAtomicRecoveryFirstBasePrefixes(t *testing.T) {
	for _, empty := range []bool{false, true} {
		state := initialAtomicState()
		entries := []contract.LogEntry{{Index: 0, Term: 1, Type: contract.LogNoop}}
		if empty {
			entries = nil
		}
		raw := atomicBaseFile(t, state, entries)
		for keep := 0; keep < len(raw); keep++ {
			t.Run(fmt.Sprintf("empty%t/prefix%d", empty, keep), func(t *testing.T) {
				// Публикация неполного Base исключена порядком Sync→Rename.
				// Это защитная проверка уже обнаруженного файла, не успешный исход M.
				m := newJournalMedium()
				m.seedLog("/data", raw[:keep])
				fs := newFileStorage("/data", m.writeSeam(), m.readSeam())
				err := fs.loadAll()
				if err == nil || errors.Is(err, contract.ErrLogNotFound) || fs.atomic {
					t.Fatalf("published incomplete Base accepted: prefix=%d error=%v atomic=%t", keep, err, fs.atomic)
				}
				if !bytes.Equal(m.durableLog("/data"), raw[:keep]) {
					t.Fatal("failed load changed evidence")
				}
				t.Logf("point=published-prefix/%d X1=(%+v,%+v) persistence_success=false external_reply=not_applicable error=%v outside_model=true", keep, state, entries, err)
			})
		}
	}
}

func TestAtomicRecoveryBaseTransitions(t *testing.T) {
	old, entries := recoverySnapshotState()
	for _, scenario := range []string{"conflict", "delete", "snapshot", "first", "first-empty"} {
		for _, retain := range []bool{false, true} {
			for _, point := range []string{"createTmp", "writeHeader", "writePayload", "syncFile", "closeFile", "rename", "syncDir", ""} {
				t.Run(fmt.Sprintf("%s/rename%t/%s", scenario, retain, point), func(t *testing.T) {
					m := newJournalMedium()
					nextLog := slices.Clone(entries)
					current := old
					current.CurrentTerm, current.VotedFor = 4, 1
					first := scenario == "first" || scenario == "first-empty"
					if !first {
						raw := append(atomicBaseFile(t, old, entries), recoveryPacket(t, atomicState, current, nil)...)
						m.seedLog("/data", raw)
					}
					next := current
					switch scenario {
					case "conflict":
						nextLog[1] = contract.LogEntry{Index: 3, Term: 4, Type: contract.LogCommand, Data: []byte("replacement")}
					case "delete":
						nextLog = nextLog[:1]
					case "snapshot":
						next.LastSnapshotIndex, next.LastSnapshotTerm = 2, 2
						next.SnapshotID = "prepared-2"
						nextLog = nextLog[1:]
					case "first", "first-empty":
						next = initialAtomicState()
						nextLog = []contract.LogEntry{{Index: 0, Term: 1, Type: contract.LogNoop}}
						if scenario == "first-empty" {
							nextLog = nil
						}
					}
					fs := openAtomicMedium(t, m)
					if !first {
						assertAtomicState(t, fs, current, entries)
					}
					m.crashOp, m.retainRename = point, retain
					result, err := recoveryStoreState(fs, contract.StateWrite{State: next, Mode: contract.ReplaceLog, Entries: nextLog})
					success := point == ""
					if (err == nil) != success || (!success && result.Writes != 0) {
						t.Fatalf("result=%+v error=%v", result, err)
					}
					if success {
						m.crash()
					}
					restartRecoveryMedium(m)
					reopened := openAtomicMedium(t, m)
					newChosen := success || (point == "syncDir" && retain)
					if first && !newChosen {
						_, _, loadErr := reopened.LoadState()
						if !errors.Is(loadErr, contract.ErrLogNotFound) {
							t.Fatalf("unpublished first Base: %v", loadErr)
						}
						t.Logf("point=%s persistence_success=false external_reply=not_applicable recovered=absent X1=(%+v,%+v)", point, next, nextLog)
						return
					}
					want, wantLog := current, entries
					if newChosen {
						want, wantLog = next, nextLog
					}
					assertAtomicState(t, reopened, want, wantLog)
					logRecoveryChoice(t, point, success, current, next, want, entries, nextLog, wantLog)
					m.crash()
					restartRecoveryMedium(m)
					assertAtomicState(t, openAtomicMedium(t, m), want, wantLog)
				})
			}
		}
	}
}

func TestAtomicRecoveryRepeatedNormalization(t *testing.T) {
	old, entries := recoverySnapshotState()
	accepted := old
	accepted.CurrentTerm, accepted.VotedFor = 4, 1
	incomplete := accepted
	incomplete.CurrentTerm, incomplete.VotedFor = 5, 2
	raw := append(atomicBaseFile(t, old, entries), recoveryPacket(t, atomicState, accepted, nil)...)
	tail := recoveryPacket(t, atomicState, incomplete, nil)
	raw = append(raw, tail[:len(tail)-1]...)
	for _, retain := range []bool{false, true} {
		for _, point := range []string{"createTmp", "writeHeader", "writePayload", "syncFile", "closeFile", "rename", "syncDir"} {
			t.Run(fmt.Sprintf("rename%t/%s", retain, point), func(t *testing.T) {
				m := newJournalMedium()
				m.seedLog("/data", raw)
				m.retainRename = retain
				for attempt := 0; attempt < 2; attempt++ {
					fs := openAtomicMedium(t, m)
					// После сохранения Rename повторное открытие закрепляет целый файл.
					failure := point
					if !fs.journal.tail {
						failure = "syncFile"
					}
					m.crashOp = failure
					got, gotLog, err := fs.LoadState()
					if !errors.Is(err, errPowerLoss) || !reflect.DeepEqual(got, contract.PersistentState{}) || gotLog != nil {
						t.Fatalf("failed load leaked state: %+v %+v %v", got, gotLog, err)
					}
					t.Logf("attempt=%d point=%s persistence_success=false error=%v", attempt, failure, err)
					restartRecoveryMedium(m)
				}
				fs := openAtomicMedium(t, m)
				assertAtomicState(t, fs, accepted, entries)
				normalized := bytes.Clone(m.durableLog("/data"))
				assertAtomicState(t, fs, accepted, entries)
				if !bytes.Equal(normalized, m.durableLog("/data")) {
					t.Fatal("second LoadState changed normalized bytes")
				}
				m.crash()
				restartRecoveryMedium(m)
				assertAtomicState(t, openAtomicMedium(t, m), accepted, entries)
				if openAtomicMedium(t, m).journal.tail {
					t.Fatal("incomplete tail reappeared")
				}
				logRecoveryChoice(t, point, true, accepted, incomplete, accepted, entries, entries, entries)
			})
		}
	}
}

func TestAtomicRecoveryIncrementalOperations(t *testing.T) {
	old, entries := recoverySnapshotState()
	next := old
	next.CurrentTerm, next.VotedFor = 4, 1
	for _, mode := range []contract.StateWriteMode{contract.KeepLog, contract.ReplaceSuffix} {
		for _, point := range []string{"openLog", "writeLog", "syncFile", "closeFile", ""} {
			t.Run(fmt.Sprintf("mode%d/%s", mode, point), func(t *testing.T) {
				m := newJournalMedium()
				m.seedLog("/data", atomicBaseFile(t, old, entries))
				fs := openAtomicMedium(t, m)
				assertAtomicState(t, fs, old, entries)
				write := contract.StateWrite{State: next, Mode: mode}
				nextLog := slices.Clone(entries)
				if mode == contract.ReplaceSuffix {
					write.FromIndex = 4
					write.Entries = []contract.LogEntry{{Index: 4, Term: 4, Type: contract.LogCommand, Data: []byte("new")}}
					nextLog = append(nextLog, write.Entries...)
				}
				m.crashOp = point
				_, err := recoveryStoreState(fs, write)
				success := point == ""
				if (err == nil) != success {
					t.Fatalf("persistence error=%v", err)
				}
				if success {
					m.crash()
				}
				restartRecoveryMedium(m)
				want, wantLog := old, entries
				if success || point == "closeFile" {
					want, wantLog = next, nextLog
				}
				assertAtomicState(t, openAtomicMedium(t, m), want, wantLog)
				logRecoveryChoice(t, point, success, old, next, want, entries, nextLog, wantLog)
			})
		}
	}
}

func TestAtomicRecoveryCorruptionDoesNotSkipPacket(t *testing.T) {
	old, entries := recoverySnapshotState()
	next := old
	next.CurrentTerm, next.VotedFor = 4, 1
	for _, kind := range []byte{atomicBase, atomicAppend, atomicState} {
		packetEntries := entries
		if kind == atomicAppend {
			packetEntries = []contract.LogEntry{{Index: 4, Term: 4, Type: contract.LogCommand, Data: []byte("new")}}
		}
		if kind == atomicState {
			packetEntries = nil
		}
		packet := recoveryPacket(t, kind, next, packetEntries)
		for _, offset := range []int{0, 4, 8, 24, 32, len(packet) - 12, len(packet) - 1} {
			t.Run(fmt.Sprintf("kind%d/corrupt%d", kind, offset), func(t *testing.T) {
				broken := bytes.Clone(packet)
				broken[offset] ^= 0xff
				raw := atomicBaseFile(t, old, entries)
				if kind == atomicBase {
					raw = encodeAtomicHeader()
				}
				raw = append(raw, broken...)
				raw = append(raw, recoveryPacket(t, atomicState, next, nil)...)
				m := newJournalMedium()
				m.seedLog("/data", raw)
				fs := newFileStorage("/data", m.writeSeam(), m.readSeam())
				err := fs.loadAll()
				if err == nil || fs.atomic || fs.journal.exists {
					t.Fatalf("corrupt packet accepted or partial state leaked: %v", err)
				}
				if !bytes.Equal(raw, m.durableLog("/data")) {
					t.Fatal("corrupt evidence changed")
				}
				t.Logf("point=%d kind=%d outside_model=true persistence_success=false error=%v", offset, kind, err)
			})
		}
	}
}
