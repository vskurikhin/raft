package raft

import (
	"testing"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

// mockTransportConflict возвращает заданные Term, Success и ConflictTerm
// в ответ на AppendEntries. Для проверки обработки конфликта терм ответа
// должен совпадать с текущим термом лидера.
type mockTransportConflict struct {
	Transport
	replyTerm    int
	success      bool
	conflictTerm int
}

func (m *mockTransportConflict) AppendEntries(_ ServerID, _ AppendEntriesArgs) (AppendEntriesReply, error) {
	return AppendEntriesReply{
		Term:         m.replyTerm,
		Success:      m.success,
		ConflictTerm: m.conflictTerm,
	}, nil
}

// TestTermIndexMap_AppendEntries проверяет, что dispatchLogsLocked
// обновляет в termIndexMap индекс последней записи текущего терма
// и сохраняет индексы предыдущих термов.
func TestTermIndexMap_AppendEntries(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	storage := store.NewMapStorage()
	// Пустой журнал создаётся полной заменой, как после первого сохранения:
	// последующая замена суффикса не завершает процесс. Состояние достижимо.
	storage.RewriteLog([]LogEntry{})
	cm := &ConsensusModule{
		leaderState: leaderState{
			matchIndex: map[int]int{0: 0},
			inflight:   make(map[int]*logFuture),
		},

		id:         0,
		storage:    storage,
		shutdownCh: make(chan struct{}),
		cmState: cmState{
			currentTerm:  1,
			lastLogIndex: 0,
			lastLogTerm:  0,
			log:          make([]LogEntry, 0),
			termIndexMap: make(map[int]int),
			configurations: configurations{
				committed: Configuration{ConfigServers: []ConfigServer{{ID: 0, Suffrage: Voter}}},
				latest:    Configuration{ConfigServers: []ConfigServer{{ID: 0, Suffrage: Voter}}},
			},
		},
	}
	defer cm.Stop()

	// Первая группа: 3 записи, все с Term=1 (cm.cmState.currentTerm=1).
	futures1 := make([]*logFuture, 3)
	for i := range futures1 {
		futures1[i] = &logFuture{
			deferError: deferError{errCh: make(chan error, 1)},
			log:        LogEntry{Type: LogCommand, Data: []byte("x")},
		}
	}
	cm.dispatchLogsLocked(futures1)

	// После 3 записей с Term=1: termIndexMap[1] = 3.
	if idx := cm.cmState.termIndexMap[1]; idx != 3 {
		t.Fatalf("termIndexMap[1] = %d, want 3", idx)
	}

	// Вторая группа: 1 запись с Term=2.
	cm.cmState.currentTerm = 2
	futures2 := []*logFuture{
		{deferError: deferError{errCh: make(chan error, 1)}, log: LogEntry{Type: LogCommand, Data: []byte("y")}},
	}
	cm.dispatchLogsLocked(futures2)

	// Проверяем termIndexMap после второй группы.
	if idx := cm.cmState.termIndexMap[2]; idx != 4 {
		t.Fatalf("termIndexMap[2] = %d, want 4", idx)
	}
	// termIndexMap[1] не должен измениться.
	if idx := cm.cmState.termIndexMap[1]; idx != 3 {
		t.Fatalf("termIndexMap[1] = %d, want 3 (unchanged)", idx)
	}
}

// TestTermIndexMap_CompactLogs проверяет, что после сжатия журнала
// termIndexMap содержит индекс последней записи каждого оставшегося
// терма. Термы, все записи которых удалены, исчезают из карты.
func TestTermIndexMap_CompactLogs(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	cm := &ConsensusModule{}
	cm.shutdownCh = make(chan struct{})
	cm.cmState.termIndexMap = make(map[int]int)
	cm.cmState.log = []LogEntry{
		{Index: 1, Term: 1},
		{Index: 2, Term: 1},
		{Index: 3, Term: 2},
		{Index: 4, Term: 3},
		{Index: 5, Term: 4},
	}
	cm.rebuildTermIndexMapLocked()

	// Проверяем начальное состояние.
	if idx := cm.cmState.termIndexMap[1]; idx != 2 {
		t.Fatalf("before compact: termIndexMap[1] = %d, want 2", idx)
	}
	if idx := cm.cmState.termIndexMap[2]; idx != 3 {
		t.Fatalf("before compact: termIndexMap[2] = %d, want 3", idx)
	}
	if idx := cm.cmState.termIndexMap[3]; idx != 4 {
		t.Fatalf("before compact: termIndexMap[3] = %d, want 4", idx)
	}
	if idx := cm.cmState.termIndexMap[4]; idx != 5 {
		t.Fatalf("before compact: termIndexMap[4] = %d, want 5", idx)
	}

	// Очищаем старые записи с Index < 3.
	cm.compactLogsLocked(3)

	// Проверяем состояние после сжатия.
	if _, ok := cm.cmState.termIndexMap[1]; ok {
		t.Fatal("termIndexMap[1] should be deleted after compact")
	}
	if idx := cm.cmState.termIndexMap[2]; idx != 3 {
		t.Fatalf("after compact: termIndexMap[2] = %d, want 3", idx)
	}
	if idx := cm.cmState.termIndexMap[3]; idx != 4 {
		t.Fatalf("after compact: termIndexMap[3] = %d, want 4", idx)
	}
	if idx := cm.cmState.termIndexMap[4]; idx != 5 {
		t.Fatalf("after compact: termIndexMap[4] = %d, want 5", idx)
	}
}

// TestTermIndexMap_AppendEntriesConflict проверяет обновление termIndexMap
// при конфликте в AppendEntries. После замены записи с индексом 3
// из карты исчезает терм 2, а терму 3 соответствует индекс 3.
func TestTermIndexMap_AppendEntriesConflict(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	storage := store.NewMapStorage()
	cm := &ConsensusModule{
		storage:    storage,
		shutdownCh: make(chan struct{}),
		cmState: cmState{
			state:        Follower,
			currentTerm:  1,
			commitIndex:  -1,
			lastApplied:  -1,
			lastLogIndex: 3,
			lastLogTerm:  2,
			log:          make([]LogEntry, 0),
			termIndexMap: make(map[int]int),
			configurations: configurations{
				committed: Configuration{ConfigServers: []ConfigServer{{ID: 0, Suffrage: Voter}}},
				latest:    Configuration{ConfigServers: []ConfigServer{{ID: 0, Suffrage: Voter}}},
			},
		},
	}
	cm.cmState.log = []LogEntry{
		{Index: 1, Term: 1},
		{Index: 2, Term: 1},
		{Index: 3, Term: 2},
	}
	// Хранилище приводится в соответствие памяти: журнал создаётся полной
	// заменой, как после первого сохранения. Состояние достижимо.
	storage.RewriteLog(cm.cmState.log)
	cm.rebuildTermIndexMapLocked()

	// AppendEntries с конфликтом на Index=3.
	args := AppendEntriesArgs{
		RPCHeader:    RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: 1},
		Term:         1,
		LeaderID:     1,
		PrevLogIndex: 2,
		PrevLogTerm:  1,
		Entries: []LogEntry{
			{Index: 3, Term: 3}, // конфликт: существующая T2->T3
		},
		LeaderCommit: -1, // не продвигать commitIndex (нет FSM)
	}
	reply := &AppendEntriesReply{}

	if err := cm.AppendEntries(args, reply); err != nil {
		t.Fatalf("AppendEntries failed: %v", err)
	}
	if !reply.Success {
		t.Fatal("AppendEntries should succeed after conflict resolution")
	}

	// Проверяем длину и последнюю запись.
	if len(cm.cmState.log) != 3 {
		t.Fatalf("log length = %d, want 3", len(cm.cmState.log))
	}
	if cm.cmState.log[2].Term != 3 {
		t.Fatalf("log[2].Term = %d, want 3", cm.cmState.log[2].Term)
	}
	if cm.cmState.log[2].Index != 3 {
		t.Fatalf("log[2].Index = %d, want 3", cm.cmState.log[2].Index)
	}

	// Проверяем termIndexMap: T2 удалён, T3 добавлен.
	if _, ok := cm.cmState.termIndexMap[2]; ok {
		t.Fatal("termIndexMap[2] should be deleted after conflict")
	}
	if idx := cm.cmState.termIndexMap[3]; idx != 3 {
		t.Fatalf("termIndexMap[3] = %d, want 3", idx)
	}
	// T1 должен остаться.
	if idx := cm.cmState.termIndexMap[1]; idx != 2 {
		t.Fatalf("termIndexMap[1] = %d, want 2", idx)
	}
}

// TestTermIndexMap_RestoreFromStorage проверяет, что при повторном
// создании узла с тем же хранилищем termIndexMap содержит индекс
// последней записи каждого терма из восстановленного журнала.
func TestTermIndexMap_RestoreFromStorage(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	storage := store.NewMapStorage()
	ready := make(chan any)
	close(ready)
	cm := newLegacyTestCM(t, 0, []int{}, transp.NewInmemTransport("test"), storage, newSnapshotTestFSM(), ready)

	// Заполняем лог.
	cm.mu.Lock()
	cm.cmState.log = []LogEntry{
		{Index: 1, Term: 1},
		{Index: 2, Term: 1},
		{Index: 3, Term: 2},
		{Index: 4, Term: 3},
	}
	cm.cmState.lastLogIndex = 4
	cm.cmState.lastLogTerm = 3
	cm.rebuildTermIndexMapLocked()
	cm.cmState.state = Follower
	cm.cmState.currentTerm = 1
	cm.persistToStorageLocked(persistSourceTest)
	cm.mu.Unlock()
	cm.Stop()

	// Создаём новый CM с тем же storage.
	storage2 := storage
	ready2 := make(chan any)
	close(ready2)

	// Восстанавливаем через прямой вызов (NewConsensusModule вызывает restoreFromStorage).
	cm2 := newLegacyTestCM(t, 0, []int{}, transp.NewInmemTransport("test"), storage2, newSnapshotTestFSM(), ready2)
	defer cm2.Stop()

	cm2.mu.Lock()
	defer cm2.mu.Unlock()

	// Проверяем termIndexMap.
	if len(cm2.cmState.termIndexMap) != 3 {
		t.Fatalf("termIndexMap length = %d, want 3", len(cm2.cmState.termIndexMap))
	}
	if idx := cm2.cmState.termIndexMap[1]; idx != 2 {
		t.Fatalf("termIndexMap[1] = %d, want 2", idx)
	}
	if idx := cm2.cmState.termIndexMap[2]; idx != 3 {
		t.Fatalf("termIndexMap[2] = %d, want 3", idx)
	}
	if idx := cm2.cmState.termIndexMap[3]; idx != 4 {
		t.Fatalf("termIndexMap[3] = %d, want 4", idx)
	}
}

// TestTermIndexMap_LeaderSendAEsConflictLookup проверяет, что лидер
// вычисляет nextIndex как termIndexMap[ConflictTerm] + 1, если
// в его журнале есть записи указанного терма.
func TestTermIndexMap_LeaderSendAEsConflictLookup(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	mock := &mockTransportConflict{replyTerm: 2, success: false, conflictTerm: 2}
	cm := &ConsensusModule{
		leaderState: leaderState{
			nextIndex:  map[int]int{1: 3},
			matchIndex: map[int]int{1: -1},
		},

		id:         0,
		transport:  mock,
		shutdownCh: make(chan struct{}),
		cmState: cmState{
			state:        Leader,
			currentTerm:  2,
			log:          make([]LogEntry, 0),
			lastLogIndex: 3,
			lastLogTerm:  2,
			commitIndex:  -1,
			termIndexMap: make(map[int]int),
			configurations: configurations{
				committed: Configuration{
					ConfigServers: []ConfigServer{
						{ID: 0, Suffrage: Voter},
						{ID: 1, Suffrage: Voter},
					},
				},
				latest: Configuration{
					ConfigServers: []ConfigServer{
						{ID: 0, Suffrage: Voter},
						{ID: 1, Suffrage: Voter},
					},
				},
			},
		},
	}
	cm.cmState.log = []LogEntry{
		{Index: 1, Term: 1},
		{Index: 2, Term: 2},
		{Index: 3, Term: 2},
	}
	cm.rebuildTermIndexMapLocked()

	// Проверяем pre-condition.
	if idx := cm.cmState.termIndexMap[2]; idx != 3 {
		t.Fatalf("pre: termIndexMap[2] = %d, want 3", idx)
	}

	// Вызываем leaderSendAEsToPeer с ConflictTerm=2.
	cm.leaderSendAEsToPeer(1, 2, 0, true)

	// Проверяем nextIndex: должен быть 4 (последний LogEntry.Index с term=2 это 3, +1).
	cm.mu.Lock()
	ni := cm.leaderState.nextIndex[1]
	cm.mu.Unlock()
	if ni != 4 {
		t.Fatalf("nextIndex[1] = %d, want 4 (LogEntry.Index 3 + 1)", ni)
	}
}

// TestTermIndexMap_SlicePositionBug проверяет расчёт nextIndex
// по индексу записи журнала. В тесте заданы индексы 100, 200 и 300.
// Последняя запись терма 2 занимает позицию 2 в срезе, но её индекс
// равен 300, поэтому nextIndex должен стать равным 301.
func TestTermIndexMap_SlicePositionBug(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	mock := &mockTransportConflict{replyTerm: 2, success: false, conflictTerm: 2}
	cm := &ConsensusModule{
		leaderState: leaderState{
			nextIndex:  map[int]int{1: 3},
			matchIndex: map[int]int{1: -1},
		},

		id:         0,
		transport:  mock,
		shutdownCh: make(chan struct{}),
		cmState: cmState{
			state:        Leader,
			currentTerm:  2,
			log:          make([]LogEntry, 0),
			lastLogIndex: 300,
			lastLogTerm:  2,
			commitIndex:  -1,
			termIndexMap: make(map[int]int),
			configurations: configurations{
				committed: Configuration{
					ConfigServers: []ConfigServer{
						{ID: 0, Suffrage: Voter},
						{ID: 1, Suffrage: Voter},
					},
				},
				latest: Configuration{
					ConfigServers: []ConfigServer{
						{ID: 0, Suffrage: Voter},
						{ID: 1, Suffrage: Voter},
					},
				},
			},
		},
	}
	// Лог после сжатия: записи начинаются с Index=100.
	cm.cmState.log = []LogEntry{
		{Index: 100, Term: 1},
		{Index: 200, Term: 2},
		{Index: 300, Term: 2},
	}
	cm.rebuildTermIndexMapLocked()

	// Проверяем, что termIndexMap хранит LogEntry.Index, а не slice position.
	if idx := cm.cmState.termIndexMap[2]; idx != 300 {
		t.Fatalf("termIndexMap[2] = %d, want 300 (LogEntry.Index, not slice position)", idx)
	}

	// Вызываем leaderSendAEsToPeer с ConflictTerm=2.
	cm.leaderSendAEsToPeer(1, 2, 0, true)

	// Проверяем nextIndex: должен быть 301 (LogEntry.Index 300 + 1).
	cm.mu.Lock()
	ni := cm.leaderState.nextIndex[1]
	cm.mu.Unlock()
	if ni != 301 {
		t.Fatalf("nextIndex[1] = %d, want 301 (LogEntry.Index 300 + 1). "+
			"Old slices.Backward code would give 3 (slice position+1)!", ni)
	}
}

// TestTermIndexMap_NoSlicesImport не содержит проверок.
// Компиляция пакета не подтверждает отсутствие импорта slices
// или использование termIndexMap.
func TestTermIndexMap_NoSlicesImport(t *testing.T) {
	// Импорт "slices" был удалён в пользу прямого map lookup.
	// Перекомпиляция пакета подтверждает отсутствие ошибок.
}
