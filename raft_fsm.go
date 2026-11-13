package raft

import (
	"io"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// FSM — интерфейс машины состояний клиента Raft.
// Все зафиксированные записи журнала применяются к FSM через Apply.
// После применения всех записей FSM может создавать снимки
// через Snapshot и восстанавливаться из них через Restore.
//
// Контракт владения переданной записью: ConsensusModule
// не изменяет запись журнала и её payload после фиксации — FSM получает
// собственную копию структуры LogEntry. При условии, что вызывающий Apply
// не изменяет переданную команду после передачи, payload иммутабелен и его
// удержание после возврата из Apply допустимо (этим пользуется
// CommitChannelFSM). Мутировать payload FSM не должна: его байты разделяются
// между журналом и FSM.
//
// Apply/ApplyBatch, Snapshot и Restore во время работы последовательно
// выполняются в runFSM. Стартовый Restore выполняется до запуска горутин.
// После установки снимка покрытые им записи не применяются повторно.
//
// Пользовательская FSM может закрыть переданный Restore reader. CM всегда
// завершает его закрытие и проверяет первую ошибку; физический Close выполняется
// один раз. Reader нельзя удерживать после возврата Restore, читать в фоне
// или приводить к конкретному файловому типу. Read/Close не конкурентны.
// Ошибка начавшегося Restore или первого Close завершает процесс: отката
// частично изменённой произвольной FSM нет.
//
// Каждый callback обязан завершаться. CM.Stop() ждёт runFSM и не отменяет
// зависший пользовательский вызов. CommitChannelFSM требует живого читателя
// канала фиксации на всё время работы узла.
type FSM interface {
	Apply(*LogEntry) any

	// Snapshot возвращает снимок текущего состояния FSM.
	// Должен выполняться быстро — только захват состояния.
	// Дорогая сериализация выполняется в FSMSnapshot.Persist.
	Snapshot() (FSMSnapshot, error)

	// Restore восстанавливает состояние FSM из снимка.
	// Должен сбросить все предыдущее состояние.
	Restore(io.ReadCloser) error
}

// FSMSnapshot — снимок состояния FSM, готовый к сохранению на диск.
// Создаётся в FSM.Snapshot(), сериализуется в SnapshotSink через Persist.
//
// Контракт: Release вызывается всегда, даже если Persist не был вызван.
type FSMSnapshot interface {
	// Persist пишет во временный приёмник CM. Close завершает ввод,
	// но устойчивую публикацию выполняет CM после возврата Persist.
	// До завершения операции объект нельзя искать через List/Open.
	Persist(SnapshotSink) error
	Release()
}

// CommitChannelFSM оборачивает chan<- CommitEntry в FSM для
// обратной совместимости с тестовой инфраструктурой.
//
// Это test-only обёртка: она передаёт log.Data в канал и тем самым
// удерживает payload после возврата из Apply. Опубликованные байты
// неизменяемы: после возврата Apply исходный буфер вызывающего уже
// отделён копией, а потребитель канала может удерживать Data, но для
// изменения обязан создать собственную копию.
type CommitChannelFSM struct {
	commitChan chan<- CommitEntry
}

var _ FSM = (*CommitChannelFSM)(nil)

func NewCommitChannelFSM(commitChan chan<- CommitEntry) *CommitChannelFSM {
	return &CommitChannelFSM{commitChan: commitChan}
}

func (f *CommitChannelFSM) Apply(log *LogEntry) any {
	if log.Type == LogNoop {
		return nil
	}
	f.commitChan <- CommitEntry{
		Data:  log.Data,
		Index: log.Index,
		Term:  log.Term,
	}
	return nil
}

func (f *CommitChannelFSM) Snapshot() (FSMSnapshot, error) {
	return nil, contract.ErrNotImplemented
}

func (f *CommitChannelFSM) Restore(_ io.ReadCloser) error {
	return contract.ErrNotImplemented
}

// BatchingFSM — опциональное расширение FSM для группового применения
// записей журнала. Если FSM клиента реализует этот интерфейс, runFSM
// вызывает ApplyBatch вместо последовательных вызовов Apply.
type BatchingFSM interface {
	FSM

	// ApplyBatch получает срез зафиксированных записей журнала и применяет
	// их к FSM за один вызов. Длина возвращаемого среза должна совпадать
	// с длиной входного — каждый ответ соответствует записи с тем же
	// индексом. Нарушение контракта приводит к ошибке
	// ErrBatchFSMResponseMismatch, которой отвечаются все future батча.
	//
	// Контракт владения и потоковая модель — как у FSM.Apply: переданные
	// *LogEntry — собственные копии, изменять их и payload не следует;
	// вызов выполняется из горутины runFSM.
	ApplyBatch([]*LogEntry) []any
}
