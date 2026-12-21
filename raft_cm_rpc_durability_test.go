package raft

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

// newAEDurabilityCM собирает ведомого с постоянным хранилищем в каталоге dir
// и сохраняет исходное состояние на диск, чтобы последующие записи можно было
// считать от установившейся точки.
func newAEDurabilityCM(dir string) (*ConsensusModule, *store.FileStorage) {
	storage := store.NewFileStorage(dir)
	cm := &ConsensusModule{storage: storage}
	cm.cmState.state = Follower
	cm.cmState.currentTerm = 1
	cm.cmState.votedFor = -1
	cm.cmState.lastSnapshotIndex = -1
	cm.cmState.lastSnapshotTerm = -1
	cm.cmState.lastLogIndex = -1
	cm.cmState.lastLogTerm = -1
	cm.cmState.commitIndex = -1
	cm.cmState.lastApplied = -1
	cm.cmState.fsmAppliedIndex = -1
	cm.cmState.termIndexMap = make(map[int]int)
	cm.markLogRewriteDirtyLocked()
	cm.mu.Lock()
	cm.persistToStorageLocked(persistSourceTest)
	cm.mu.Unlock()
	return cm, storage
}

// atomicProtocolStorage считает завершённые пакеты, а не системные вызовы.
// Точный бюджет Sync/Rename проверяется внутри пакета store.
type atomicProtocolStorage struct {
	*store.FileStorage
	packets uint64
}

func (s *atomicProtocolStorage) StoreState(write StateWrite) LogWriteResult {
	result := s.FileStorage.StoreState(write)
	s.packets += result.Writes
	return result
}

// newAtomicAEDurabilityCM собирает ведомого без снимков в атомарном профиле.
// Начальная запись выполнена до измерения операций обработчиков.
func newAtomicAEDurabilityCM(t *testing.T, dir string) (*ConsensusModule, *atomicProtocolStorage) {
	t.Helper()
	storage := &atomicProtocolStorage{FileStorage: store.NewFileStorage(dir)}
	cm := newAtomicStorageCM(storage)
	cm.cmState.currentTerm = 1
	cm.cmState.leaderID = -1
	cm.setInitialConfiguration()
	if err := cm.initStorage(true); err != nil {
		t.Fatal(err)
	}
	persistAtomicTest(cm, persistSourceTest)
	if cm.atomicStorage == nil {
		t.Fatal("atomic storage not selected")
	}
	state, entries, err := storage.LoadState()
	if err != nil || state.CurrentTerm != 1 || state.VotedFor != -1 || len(entries) != 0 {
		t.Fatalf("invalid initial atomic state: %+v %v %v", state, entries, err)
	}
	return cm, storage
}

// startAEDurabilityFSM подключает к ведомому машину состояний и горутину её
// применения: без неё ветка продвижения индекса фиксации не работает.
// Вызывающий обязан закрыть cm.shutdownCh до проверки утечки горутин.
func startAEDurabilityFSM(t *testing.T, cm *ConsensusModule) *snapshotTestFSM {
	t.Helper()
	fsm := newSnapshotTestFSM()
	cm.fsm = fsm
	cm.fsmMutateCh = make(chan []*commitTuple, 16)
	cm.shutdownCh = make(chan struct{})
	cm.leaderState.inflight = make(map[int]*logFuture)
	go cm.runFSM()
	return fsm
}

// aeArgs формирует запрос AppendEntries от лидера 99 в терме 1.
func aeArgs(prevLogIndex, prevLogTerm, leaderCommit int, entries []LogEntry) AppendEntriesArgs {
	return AppendEntriesArgs{
		RPCHeader:    RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: 99},
		Term:         1,
		LeaderID:     99,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: leaderCommit,
	}
}

// readLogFromDisk открывает каталог новым экземпляром хранилища и возвращает
// журнал, фактически лежащий на диске.
func readLogFromDisk(t *testing.T, dir string) []LogEntry {
	t.Helper()
	log, err := store.NewFileStorage(dir).LoadLog()
	if err != nil {
		t.Fatalf("LoadLog: %v", err)
	}
	return log
}

// TestAppendEntries_LogDurableBeforeSuccess проверяет, что ведомый отвечает
// Success только после того, как принятые записи стали долговечными, даже
// когда лидер не продвигает индекс фиксации.
func TestAppendEntries_LogDurableBeforeSuccess(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	dir := t.TempDir()
	cm, _ := newAtomicAEDurabilityCM(t, dir)

	entries := []LogEntry{{Index: 0, Term: 1, Type: LogCommand, Data: []byte("k0=v0")}}
	var reply AppendEntriesReply
	if err := cm.AppendEntries(aeArgs(-1, -1, -1, entries), &reply); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	if !reply.Success {
		t.Fatal("reply.Success = false, want true")
	}

	cm.mu.Lock()
	commitIndex := cm.cmState.commitIndex
	cm.mu.Unlock()
	if commitIndex != -1 {
		t.Fatalf("commitIndex = %d, want -1: commit index must not advance", commitIndex)
	}

	state, onDisk, err := store.NewFileStorage(dir).LoadState()
	if err != nil || state.CurrentTerm != 1 || state.VotedFor != -1 || state.LastSnapshotIndex != -1 {
		t.Fatalf("atomic recovery: state=%+v error=%v", state, err)
	}
	if len(onDisk) != 1 || onDisk[0].Index != 0 || onDisk[0].Term != 1 {
		t.Fatalf("log on disk = %+v, want one entry (index 0, term 1) before Success", onDisk)
	}
}

// TestAppendEntries_LogDurableWithCommitAdvance проверяет, что поведение при
// продвижении индекса фиксации не изменилось: журнал долговечен, записи
// применены к машине состояний.
func TestAppendEntries_LogDurableWithCommitAdvance(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	dir := t.TempDir()
	cm, _ := newAtomicAEDurabilityCM(t, dir)
	fsm := startAEDurabilityFSM(t, cm)
	defer close(cm.shutdownCh)

	entries := []LogEntry{{Index: 0, Term: 1, Type: LogCommand, Data: []byte("k0=v0")}}
	var reply AppendEntriesReply
	if err := cm.AppendEntries(aeArgs(-1, -1, 0, entries), &reply); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	if !reply.Success {
		t.Fatal("reply.Success = false, want true")
	}

	cm.mu.Lock()
	commitIndex := cm.cmState.commitIndex
	cm.mu.Unlock()
	if commitIndex != 0 {
		t.Fatalf("commitIndex = %d, want 0", commitIndex)
	}

	state, onDisk, err := store.NewFileStorage(dir).LoadState()
	if err != nil || state.CurrentTerm != 1 || state.VotedFor != -1 || state.LastSnapshotIndex != -1 {
		t.Fatalf("atomic recovery: state=%+v error=%v", state, err)
	}
	if len(onDisk) != 1 || onDisk[0].Index != 0 || onDisk[0].Term != 1 {
		t.Fatalf("log on disk = %+v, want one entry (index 0, term 1)", onDisk)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		if fsm.getState("k0") == "v0" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("entry was not applied to FSM")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestAppendEntries_HeartbeatNoWrites проверяет, что пульс без записей
// и без продвижения индекса фиксации не меняет содержимое log.dat
// и не приводит к записи пакета сохранения состояния.
func TestAppendEntries_HeartbeatNoWrites(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	dir := t.TempDir()
	cm, storage := newAtomicAEDurabilityCM(t, dir)

	before := storage.packets
	raw, err := os.ReadFile(filepath.Join(dir, "log.dat"))
	if err != nil {
		t.Fatal(err)
	}
	var reply AppendEntriesReply
	if err := cm.AppendEntries(aeArgs(-1, -1, -1, nil), &reply); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	if !reply.Success {
		t.Fatal("reply.Success = false, want true")
	}
	after, err := os.ReadFile(filepath.Join(dir, "log.dat"))
	if err != nil || !bytes.Equal(raw, after) {
		t.Fatalf("heartbeat changed WAL: %v", err)
	}
	if got := storage.packets - before; got != 0 {
		t.Fatalf("%d writes on heartbeat, want 0", got)
	}
}

// TestAppendEntries_SingleWriteWithCommitAdvance проверяет, что при приёме
// записи и одновременном продвижении индекса фиксации хранилище записывает
// ровно один пакет сохранения состояния.
func TestAppendEntries_SingleWriteWithCommitAdvance(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	dir := t.TempDir()
	cm, storage := newAtomicAEDurabilityCM(t, dir)
	startAEDurabilityFSM(t, cm)
	defer close(cm.shutdownCh)

	entries := []LogEntry{{Index: 0, Term: 1, Type: LogCommand, Data: []byte("k0=v0")}}
	beforeWrites := storage.packets
	var reply AppendEntriesReply
	if err := cm.AppendEntries(aeArgs(-1, -1, 0, entries), &reply); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	if !reply.Success {
		t.Fatal("reply.Success = false, want true")
	}
	if got := storage.packets - beforeWrites; got != 1 {
		t.Fatalf("%d journal writes on AppendEntries with commit advance, want 1", got)
	}
}

// TestPreVote_AtomicStateUnchanged проверяет отсутствие сохранения для
// предварительного голосования, включая больший предлагаемый терм.
func TestPreVote_AtomicStateUnchanged(t *testing.T) {
	for _, lastIndex := range []int{-1, 0} {
		t.Run(strconv.Itoa(lastIndex), func(t *testing.T) {
			cm, storage := newAtomicAEDurabilityCM(t, t.TempDir())
			entries := []LogEntry{{Index: 0, Term: 1, Type: LogCommand, Data: []byte("k=v")}}
			var appended AppendEntriesReply
			if err := cm.AppendEntries(aeArgs(-1, -1, -1, entries), &appended); err != nil || !appended.Success {
				t.Fatalf("seed AppendEntries: %+v %v", appended, err)
			}
			// Контакт с прежним лидером истёк; кандидат имеет тот же либо более старый журнал.
			cm.cmState.leaderLastContact = time.Time{}
			before, logs, err := storage.LoadState()
			if err != nil {
				t.Fatal(err)
			}
			recording := &atomicRecordingStorage{AtomicStorage: storage}
			cm.atomicStorage = recording
			cm.storage = recording
			writes := storage.packets
			lastTerm := 1
			if lastIndex == -1 {
				lastTerm = -1
			}
			req := &RequestPreVoteArgs{RPCHeader: RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: 2}, Term: 2, LastLogIndex: lastIndex, LastLogTerm: lastTerm}
			replies := make(chan RPCResponse, 1)
			cm.handleRPC(RPC{Command: req, RespChan: replies})
			response := <-replies
			reply, ok := response.Reply.(*RequestPreVoteReply)
			if response.Error != nil || !ok || reply.Term != 1 || reply.VoteGranted != (lastIndex == 0) {
				t.Fatalf("unexpected received PreVote response: %+v error=%v", response.Reply, response.Error)
			}
			if len(recording.writes) != 0 || recording.legacyCalls != 0 || storage.packets != writes {
				t.Fatal("PreVote performed persistence")
			}
			after, restored, err := storage.LoadState()
			if err != nil || !reflect.DeepEqual(before, after) || !reflect.DeepEqual(logs, restored) || cm.cmState.currentTerm != before.CurrentTerm || cm.cmState.votedFor != before.VotedFor {
				t.Fatalf("PreVote changed state: before=%+v after=%+v error=%v", before, after, err)
			}
		})
	}
}
