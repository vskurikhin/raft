package raft

import (
	"io"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// FSM — интерфейс машины состояний клиента Raft.
// Зафиксированные команды LogCommand применяются по одной через Apply
// или группами через ApplyBatch, если реализован [BatchingFSM].
// Служебные записи журнала машине состояний не передаются.
//
// [ConsensusModule.Apply] копирует данные команды до возврата.
// После возврата вызывающий код может менять исходный буфер.
// Машина состояний получает копию структуры LogEntry, но срез Data
// ссылается на те же байты, что и запись журнала. Их можно хранить
// после возврата из Apply или ApplyBatch. Для изменения нужна копия.
//
// Начальное восстановление из снимка выполняется до запуска горутин.
// Во время работы runFSM последовательно применяет команды, создаёт
// снимки через Snapshot и восстанавливает состояние через Restore.
// Команды, вошедшие в установленный снимок, повторно не применяются.
//
// Restore может закрыть переданный поток. Узел в любом случае вызывает
// Close и проверяет результат первого закрытия. Сам поток закрывается
// один раз. Нельзя одновременно читать и закрывать поток, читать его
// в фоне, сохранять после возврата из Restore или приводить к конкретному
// типу файла. Ошибка Restore или закрытия потока при восстановлении
// завершает процесс, поскольку отменить частичное восстановление нельзя.
//
// Каждый метод должен завершаться. [ConsensusModule.Stop] ждёт окончания
// работы runFSM и не прерывает вызовы машины состояний.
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

// FSMSnapshot хранит состояние, зафиксированное при вызове [FSM.Snapshot].
// Пока Persist записывает снимок в SnapshotSink, машина состояний может
// применять новые команды. Они не должны менять содержимое снимка.
// После получения снимка узел вызывает Release даже при ошибке
// до вызова Persist.
type FSMSnapshot interface {
	// Persist пишет во временный приёмник CM. Close завершает ввод,
	// но устойчивую публикацию выполняет CM после возврата Persist.
	// До завершения операции объект нельзя искать через List/Open.
	Persist(SnapshotSink) error
	Release()
}

// CommitChannelFSM передаёт команды в канал фиксации для тестов.
// Пока узел работает, из канала нужно читать, иначе Apply может
// заблокировать остановку узла. Поле CommitEntry.Data содержит данные
// записи журнала без дополнительного копирования. Получатель может
// хранить эти данные, но для изменения должен сделать копию.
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

// BatchingFSM расширяет [FSM] для группового применения команд.
// Для каждой группы с командами LogCommand метод runFSM вызывает
// ApplyBatch один раз.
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
