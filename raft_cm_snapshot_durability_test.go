package raft

import (
	"bytes"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

// errStorageWriteAborted — значение паники прерывающего хранилища.
var errStorageWriteAborted = errors.New("storage write aborted")

// abortOnWriteStorage — хранилище, прерывающее исполнение на первой записи
// после взведения. Моделирует единственный способ, которым постоянное
// хранилище может сообщить о невозможности записи: Storage.Set не
// возвращает ошибку, поэтому FileStorage при отказе записи завершает
// исполнение через log.Fatalf. Прерывание внутри процесса позволяет
// наблюдать, что узел успел пообещать лидеру к моменту отказа записи.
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

// Методы StoreLogEntries и RewriteLog переопределены явно: из‑за встраивания
// *MapStorage эти методы автоматически доступны, но без явного переопределения
// управляемая точка отказа не сработала бы на пути записи журнала.
// Скалярные и журнальные отказы проверяются раздельно.
func (s *abortOnWriteStorage) StoreLogEntries(fromIndex int, entries []LogEntry) LogWriteResult {
	s.maybeAbort(true)
	return s.MapStorage.StoreLogEntries(fromIndex, entries)
}

func (s *abortOnWriteStorage) RewriteLog(entries []LogEntry) LogWriteResult {
	s.maybeAbort(true)
	return s.MapStorage.RewriteLog(entries)
}

// maybeAbort прерывает выполнение операции записи, если ранее была активирована
// точка отказа. Параметр journal указывает, что операция относится к журналу:
// в этом случае дополнительно учитывается состояние флага journalArmed.
func (s *abortOnWriteStorage) maybeAbort(journal bool) {
	if s.armed.Load() || (journal && s.journalArmed.Load()) {
		s.hits.Add(1)
		panic(errStorageWriteAborted)
	}
}

// Эти проверки используют legacy-профиль: атомарный CM пока не допускает снимки.
// newAbortOnWriteInstallSnapshotCM собирает ведомого с уже установленным
// снимком (lastSnapshotIndex=10, терм 2, пустой журнал) и хранилищем,
// прерывающим запись постоянного состояния.
func newAbortOnWriteInstallSnapshotCM() (*ConsensusModule, *abortOnWriteStorage) {
	storage := &abortOnWriteStorage{MapStorage: store.NewMapStorage()}
	cm, _ := newInstallSnapshotCM()
	cm.storage = storage
	return cm, storage
}

// runInstallSnapshotUntilAbort доставляет InstallSnapshot в обработчик из
// отдельной горутины и возвращает ответ, отправленный отложенным блоком.
// Прерывание записи постоянного состояния поглощается; любая другая паника
// пробрасывается дальше.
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

// TestInstallSnapshot_NotSuccessfulBeforePersist проверяет порядок
// «сохранение → Success» на отказе скалярной записи: если запись постоянного
// состояния не завершилась, ведомый не имеет права сообщить лидеру об
// успешной установке снимка. Ответ об успехе, выставленный до сохранения,
// означал бы, что лидер перестанет досылать снимок, а ведомый после
// перезапуска его не найдёт.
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

// TestInstallSnapshot_NotSuccessfulBeforeJournalPersist проверяет тот же
// порядок на отказе именно операции журнала: скаляры снимка записаны, но
// полная замена журнала не завершилась — Success всё равно обязан быть
// ложным. Переопределение обеих операций журнала не позволяет
// promoted-методу обойти управляемую точку отказа.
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

// TestInstallSnapshot_StateDurableOnSuccess проверяет вторую половину того
// же порядка: к моменту, когда ведомый отвечает Success, водяные знаки
// снимка и уплотнённый журнал уже лежат в хранилище.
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
