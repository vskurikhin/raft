package raft

import (
	"fmt"
	"io"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/store"
)

// benchNoopFSM реализует FSM без изменения состояния.
type benchNoopFSM struct{}

func (benchNoopFSM) Apply(*LogEntry) any { return nil }

func (benchNoopFSM) Snapshot() (FSMSnapshot, error) { return nil, nil }

func (benchNoopFSM) Restore(io.ReadCloser) error { return nil }

// newBenchCM создаёт узел с FileStorage в каталоге dir без запуска горутин.
func newBenchCM(dir string) *ConsensusModule {
	cm := &ConsensusModule{storage: store.NewFileStorage(dir)}
	cm.cmState.currentTerm = 1
	cm.cmState.votedFor = -1
	cm.cmState.lastSnapshotIndex = -1
	cm.cmState.lastSnapshotTerm = -1
	return cm
}

// BenchmarkPersistToStorageUnchanged измеряет сохранение четырёх значений
// через Set при неизменном журнале. FileStorage пропускает повторную запись
// тех же значений на диск. Захват и освобождение cm.mu в измерение не входят.
func BenchmarkPersistToStorageUnchanged(b *testing.B) {
	cm := newBenchCM(b.TempDir())
	cm.cmState.log = benchLogEntries(100, benchValueSizeLog)
	// Состояние незаписанных изменений сброшено — операция с журналом не требуется.
	cm.clearLogDirtyLocked()
	cm.mu.Lock()
	defer cm.mu.Unlock()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cm.persistToStorageLocked(persistSourceTest)
	}
	b.StopTimer()
}

// BenchmarkPersistToStorageLogChanged измеряет полную перезапись журнала
// на каждой итерации. Терм последней записи задаётся как i + 1.
func BenchmarkPersistToStorageLogChanged(b *testing.B) {
	cm := newBenchCM(b.TempDir())
	cm.cmState.log = benchLogEntries(100, benchValueSizeLog)
	last := len(cm.cmState.log) - 1
	cm.mu.Lock()
	defer cm.mu.Unlock()
	b.SetBytes(int64(benchValueSizeLog))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cm.cmState.log[last].Term = i + 1
		// Полная замена сохраняет прежний смысл измерения: журнал
		// переписывается целиком на каждой итерации.
		cm.markLogRewriteDirtyLocked()
		cm.persistToStorageLocked(persistSourceTest)
	}
	b.StopTimer()
}

// BenchmarkProcessLogsFileStorage измеряет вызовы processLogs при неизменном
// commitIndex = 0. Только первый вызов продвигает lastApplied с −1 до 0,
// сохраняет состояние и отправляет запись в fsmMutateCh. Остальные вызовы
// сразу возвращаются. Потребитель канала не вызывает Apply.
func BenchmarkProcessLogsFileStorage(b *testing.B) {
	cm := newBenchCM(b.TempDir())
	cm.fsm = benchNoopFSM{}
	cm.fsmMutateCh = make(chan []*commitTuple, 1024)
	cm.shutdownCh = make(chan struct{})
	cm.leaderState.inflight = make(map[int]*logFuture)
	cm.cmState.log = benchLogEntries(b.N, b.N*8)
	cm.cmState.lastLogIndex = b.N - 1
	cm.cmState.lastLogTerm = 1
	cm.cmState.lastApplied = -1
	// Состояние незаписанных изменений сброшено — processLogs сохраняет только скалярные значения.
	cm.clearLogDirtyLocked()

	// Батчи забирает отдельный потребитель: без него отправка в fsmMutateCh
	// заблокировалась бы при заполнении буфера.
	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		for {
			select {
			case <-cm.fsmMutateCh:
			case <-cm.shutdownCh:
				return
			}
		}
	}()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cm.processLogs(i)
	}
	b.StopTimer()
	close(cm.shutdownCh)
	<-consumerDone
}

// benchValueSizeLog задаёт целевой объём данных команд в байтах
// для измерений сохранения журнала.
const benchValueSizeLog = 97 * 1024

// benchLogEntries создаёт entries записей типа LogCommand. Параметр
// totalBytes задаёт примерный суммарный размер полей Data без заголовков
// записей и служебных данных журнала.
func benchLogEntries(entries, totalBytes int) []LogEntry {
	payload := totalBytes / entries
	log := make([]LogEntry, 0, entries)
	for i := 0; i < entries; i++ {
		log = append(log, LogEntry{
			Index: i,
			Term:  1,
			Type:  LogCommand,
			Data:  []byte(fmt.Sprintf("%0*d", payload, i)),
		})
	}
	return log
}
