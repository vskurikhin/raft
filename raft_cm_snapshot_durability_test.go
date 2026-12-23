package raft

import (
	"bytes"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

// errStorageWriteAborted служит значением panic при имитации сбоя записи.
var errStorageWriteAborted = errors.New("storage write aborted")

// abortOnWriteStorage имитирует сбой записи в MapStorage. Метод Set
// не возвращает ошибку, поэтому хранилище прерывает запись вызовом panic.
// Тест перехватывает панику и проверяет ответ ведомого лидеру.
type abortOnWriteStorage struct {
	*store.MapStorage

	// armed — отказ на любой записи: и скалярной, и журнальной.
	armed atomic.Bool
	// journalArmed — отказ только на операциях журнала; скалярные записи
	// при этом проходят. Позволяет проверить скалярный и журнальный отказы
	// раздельно.
	journalArmed atomic.Bool
	hits         atomic.Int64
}

func (s *abortOnWriteStorage) Set(key string, value []byte) {
	s.maybeAbort(false)
	s.MapStorage.Set(key, value)
}

// StoreLogEntries и RewriteLog вызывают maybeAbort перед записью журнала.
// Без этих методов вызов попадал бы сразу во встроенное MapStorage.
func (s *abortOnWriteStorage) StoreLogEntries(fromIndex int, entries []LogEntry) LogWriteResult {
	s.maybeAbort(true)
	return s.MapStorage.StoreLogEntries(fromIndex, entries)
}

func (s *abortOnWriteStorage) RewriteLog(entries []LogEntry) LogWriteResult {
	s.maybeAbort(true)
	return s.MapStorage.RewriteLog(entries)
}

// maybeAbort имитирует сбой записи, увеличивая счётчик и вызывая panic.
// Флаг armed включает сбой для любой записи, а journalArmed — только для журнала.
func (s *abortOnWriteStorage) maybeAbort(journal bool) {
	if s.armed.Load() || (journal && s.journalArmed.Load()) {
		s.hits.Add(1)
		panic(errStorageWriteAborted)
	}
}

// newAbortOnWriteInstallSnapshotCM создаёт ведомого с хранилищем,
// в котором можно прервать Set или запись журнала. Для этого состояние
// и журнал сохраняются раздельно. При атомарном сохранении обе операции
// заменяет один вызов StoreState.
func newAbortOnWriteInstallSnapshotCM() (*ConsensusModule, *abortOnWriteStorage) {
	storage := &abortOnWriteStorage{MapStorage: store.NewMapStorage()}
	cm, _ := newInstallSnapshotCM()
	cm.storage = storage
	return cm, storage
}

// runInstallSnapshotUntilAbort запускает runFSM и обработчик InstallSnapshot
// в отдельных горутинах и возвращает ответ ведомого. В горутине runFSM
// перехватывает только панику с ошибкой errStorageWriteAborted.
func runInstallSnapshotUntilAbort(
	t *testing.T, cm *ConsensusModule, req *InstallSnapshotRequest, data []byte,
) InstallSnapshotResponse {
	t.Helper()
	respCh := make(chan RPCResponse, 1)
	done := make(chan struct{})
	fsmDone := make(chan struct{})
	go func() {
		defer close(fsmDone)
		defer close(cm.shutdownCh)
		defer func() {
			r := recover()
			if err, ok := r.(error); ok && errors.Is(err, errStorageWriteAborted) {
				return
			}
			if r != nil {
				panic(r)
			}
		}()
		cm.runFSM()
	}()
	go func() {
		defer close(done)
		cm.handleInstallSnapshot(RPC{Command: req, Reader: bytes.NewReader(data), RespChan: respCh}, req)
	}()
	<-done
	<-fsmDone

	resp := <-respCh
	reply, ok := resp.Reply.(*InstallSnapshotResponse)
	if !ok {
		t.Fatalf("unexpected reply type %T", resp.Reply)
	}
	return *reply
}

// TestInstallSnapshot_NotSuccessfulBeforePersist проверяет, что при сбое
// первого вызова Set ведомый не подтверждает установку снимка.
func TestInstallSnapshot_NotSuccessfulBeforePersist(t *testing.T) {
	t.Log("profile=legacy; atomic snapshot integration is deferred")
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	cm, storage := newAbortOnWriteInstallSnapshotCM()
	if cm.atomicStorage != nil {
		t.Fatal("expected legacy snapshot profile")
	}
	data := installSnapshotRequestData(t, map[string]string{"k0": "v0"})
	req := installSnapshotRequest(99, 12, 2, data) // новее имеющегося (10)

	storage.armed.Store(true)
	reply := runInstallSnapshotUntilAbort(t, cm, req, data)

	if got := storage.hits.Load(); got == 0 {
		t.Fatal("запись постоянного состояния не была достигнута: приспособление не проверяет порядок")
	}
	if reply.Success {
		t.Fatal("Success=true при незавершённой записи постоянного состояния: ответ выставлен до персиста")
	}
}

// TestInstallSnapshot_NotSuccessfulBeforeJournalPersist проверяет, что
// ведомый не подтверждает установку снимка при сбое замены журнала,
// даже если все четыре значения уже сохранены через Set.
func TestInstallSnapshot_NotSuccessfulBeforeJournalPersist(t *testing.T) {
	t.Log("profile=legacy; atomic snapshot integration is deferred")
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	cm, storage := newAbortOnWriteInstallSnapshotCM()
	if cm.atomicStorage != nil {
		t.Fatal("expected legacy snapshot profile")
	}
	data := installSnapshotRequestData(t, map[string]string{"k0": "v0"})
	req := installSnapshotRequest(99, 12, 2, data) // новее имеющегося (10)

	storage.journalArmed.Store(true)
	reply := runInstallSnapshotUntilAbort(t, cm, req, data)

	if got := storage.hits.Load(); got == 0 {
		t.Fatal("операция журнала не была достигнута: скалярный и журнальный отказы не разделены")
	}
	if reply.Success {
		t.Fatal("Success=true при незавершённой замене журнала: ответ выставлен до персиста")
	}
}

// TestInstallSnapshot_StateDurableOnSuccess проверяет содержимое MapStorage
// после успешного ответа ведомого. Индекс и терм снимка должны быть сохранены,
// а журнал должен быть пуст.
func TestInstallSnapshot_StateDurableOnSuccess(t *testing.T) {
	t.Log("profile=legacy; atomic snapshot integration is deferred")
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	cm, _ := newInstallSnapshotCM()
	if cm.atomicStorage != nil {
		t.Fatal("expected legacy snapshot profile")
	}
	storage, ok := cm.storage.(*store.MapStorage)
	if !ok {
		t.Fatalf("unexpected storage type %T", cm.storage)
	}
	data := installSnapshotRequestData(t, map[string]string{"k0": "v0"})
	req := installSnapshotRequest(99, 12, 2, data) // новее имеющегося (10)

	reply := driveInstallSnapshotRPC(t, cm, req, data)
	if !reply.Success {
		t.Fatalf("InstallSnapshot: Success=false: %+v", reply)
	}

	onDisk, err := storage.LoadLog()
	if err != nil {
		t.Fatalf("журнал отсутствует или не читается при Success=true: %v", err)
	}
	if len(onDisk) != 0 {
		t.Fatalf("журнал в хранилище = %+v, want пустой (уплотнён по индексу снимка)", onDisk)
	}

	for key, want := range map[string]int{"lastSnapshotIndex": 12, "lastSnapshotTerm": 2} {
		raw, found := storage.Get(key)
		if !found {
			t.Fatalf("ключ %s отсутствует в хранилище при Success=true", key)
		}
		var got int
		gobDecode(t, raw, &got)
		if got != want {
			t.Fatalf("%s в хранилище = %d, want %d", key, got, want)
		}
	}
}
