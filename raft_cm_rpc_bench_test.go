package raft

import (
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/store"
)

// Исходный размер журнала ведомого и число записей в добавляемой группе
// фиксированы, чтобы результаты замеров можно было сравнивать.
const (
	benchAppendInitialLog = 100
	benchAppendBatch      = 16
)

// benchAppendData содержит данные каждой добавляемой команды.
// В ходе замера ведомый сохраняет команды без их применения.
var benchAppendData = []byte("cmd")

// newAppendEntriesBenchCM создаёт ведомого без запуска горутин.
// Журнал содержит n записей LogCommand терма 1 с индексами от 1 до n.
// Индекс фиксации равен n, поэтому при LeaderCommit ≤ n обработчик
// не вызывает processLogs.
func newAppendEntriesBenchCM(n int) *ConsensusModule {
	cm := &ConsensusModule{}
	cm.storage = store.NewMapStorage()
	cm.cmState.state = Follower
	cm.cmState.currentTerm = 1
	cm.cmState.votedFor = -1
	cm.cmState.lastSnapshotIndex = -1
	cm.cmState.lastSnapshotTerm = -1
	cm.cmState.commitIndex = n
	cm.cmState.log = make([]LogEntry, n)
	for i := range cm.cmState.log {
		cm.cmState.log[i] = LogEntry{
			Index: i + 1,
			Term:  1,
			Type:  LogCommand,
		}
	}
	cm.cmState.lastLogIndex = n
	cm.cmState.lastLogTerm = 1
	cm.cmState.termIndexMap = map[int]int{1: n}
	// Хранилище приводится в соответствие памяти: журнал создаётся полной
	// заменой, как после первого сохранения. Состояние достижимо, и
	// последующие замены суффикса не завершают процесс.
	cm.storage.RewriteLog(cm.cmState.log)
	cm.clearLogDirtyLocked()
	return cm
}

// makeAppendEntriesBatch создаёт n записей терма term.
// Индексы идут подряд, начиная с startIndex.
func makeAppendEntriesBatch(startIndex, n, term int) []LogEntry {
	entries := make([]LogEntry, n)
	for i := range entries {
		entries[i] = LogEntry{
			Index: startIndex + i,
			Term:  term,
			Type:  LogCommand,
			Data:  benchAppendData,
		}
	}
	return entries
}

// BenchmarkCMAppendEntriesHeartbeat измеряет время обработки пульса
// на ведомом. Запрос AppendEntries без записей указывает на конец
// журнала и не продвигает индекс фиксации.
func BenchmarkCMAppendEntriesHeartbeat(b *testing.B) {
	cm := newAppendEntriesBenchCM(benchAppendInitialLog)
	args := AppendEntriesArgs{
		RPCHeader:    RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: 99},
		Term:         cm.cmState.currentTerm,
		LeaderID:     99,
		PrevLogIndex: cm.cmState.lastLogIndex,
		PrevLogTerm:  cm.cmState.lastLogTerm,
		LeaderCommit: cm.cmState.commitIndex,
	}
	var reply AppendEntriesReply

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = cm.AppendEntries(args, &reply)
	}
}

// BenchmarkCMAppendEntriesEntries измеряет время добавления группы
// из benchAppendBatch записей на ведомом через AppendEntries.
// Перед каждым вызовом исходный журнал восстанавливается и группа
// формируется заново. Время подготовки исключено из замера.
func BenchmarkCMAppendEntriesEntries(b *testing.B) {
	cm := newAppendEntriesBenchCM(benchAppendInitialLog)
	baseLog := cm.cmState.log
	var reply AppendEntriesReply

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Подготовка на итерацию: восстановление согласованного состояния
		// ведомого и пересоздание батча. Не входит в измеряемый путь.
		b.StopTimer()
		cm.cmState.log = baseLog
		cm.cmState.lastLogIndex = benchAppendInitialLog
		cm.cmState.lastLogTerm = 1
		cm.cmState.termIndexMap = map[int]int{1: benchAppendInitialLog}
		args := AppendEntriesArgs{
			RPCHeader:    RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: 99},
			Term:         1,
			LeaderID:     99,
			PrevLogIndex: benchAppendInitialLog,
			PrevLogTerm:  1,
			Entries:      makeAppendEntriesBatch(benchAppendInitialLog+1, benchAppendBatch, 1),
			LeaderCommit: benchAppendInitialLog,
		}
		b.StartTimer()

		_ = cm.AppendEntries(args, &reply)
	}
}

// BenchmarkCMAppendEntriesConflict измеряет обработчик AppendEntries на
// ведомом в ветке конфликтного ответа: PrevLogTerm не совпадает с термом
// записи журнала на PrevLogIndex, поэтому обработчик строит ответ с
// ConflictIndex/ConflictTerm. Журнал и индекс фиксации не меняются.
func BenchmarkCMAppendEntriesConflict(b *testing.B) {
	cm := newAppendEntriesBenchCM(benchAppendInitialLog)
	args := AppendEntriesArgs{
		RPCHeader:    RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: 99},
		Term:         cm.cmState.currentTerm,
		LeaderID:     99,
		PrevLogIndex: cm.cmState.lastLogIndex,
		PrevLogTerm:  0, // не совпадает с термом 1 записи журнала
		LeaderCommit: cm.cmState.commitIndex,
	}
	var reply AppendEntriesReply

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = cm.AppendEntries(args, &reply)
	}
}
