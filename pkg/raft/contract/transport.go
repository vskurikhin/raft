package contract

import (
	"errors"
	"io"
)

// ErrNotImplemented означает, что реализация не поддерживает операцию.
// Оба транспорта возвращают эту ошибку при вызове AppendEntriesPipeline,
// а CommitChannelFSM — при вызовах Snapshot и Restore.
var ErrNotImplemented = errors.New("raft: not implemented")

// ErrNotReachable означает, что во внутрипроцессном транспорте нет
// подключения к соседу. Если TCP-транспорту неизвестен адрес соседа,
// он возвращает отдельную ошибку с идентификатором узла.
var ErrNotReachable = errors.New("raft: peer not reachable")

// TimeoutNowRequest — запрос лидера к выбранному ведомому при передаче
// лидерства. Ведомый должен сразу начать выборы без предварительного
// голосования.
type TimeoutNowRequest struct {
	RPCHeader
}

// TimeoutNowResponse сообщает терм узла и указывает, начал ли он
// выборы по запросу TimeoutNow.
type TimeoutNowResponse struct {
	RPCHeader

	Success bool
	Term    int
}

// InstallSnapshotRequest содержит терм и идентификатор лидера,
// индекс и терм последней записи снимка (LastLogIndex и LastLogTerm).
// Configuration содержит конфигурацию кластера в формате gob,
// ConfigIndex — индекс этой конфигурации.
//
// Данные снимка передаются отдельным потоком через io.Reader.
// DataSize задаёт размер потока от 1 байта до 1 ГиБ включительно.
type InstallSnapshotRequest struct {
	RPCHeader

	Term          int
	LeaderID      int
	LastLogIndex  int
	LastLogTerm   int
	Configuration []byte
	ConfigIndex   int
	DataSize      int64
}

func (r *InstallSnapshotRequest) GetRPCHeader() RPCHeader {
	return r.RPCHeader
}

// InstallSnapshotResponse содержит текущий терм получателя и результат
// установки снимка. Success может быть равен true и без восстановления,
// если зафиксированные записи уже покрывают границу снимка.
type InstallSnapshotResponse struct {
	RPCHeader

	Term    int
	Success bool
}

func (r *InstallSnapshotResponse) GetRPCHeader() RPCHeader {
	return r.RPCHeader
}

// ServerID — тип для идентификатора (ID) сервера в кластере Raft.
type ServerID int

// ServerAddress задаёт адрес узла. Внутрипроцессный транспорт использует
// произвольное имя, например "raft-0", а TCP-транспорт — адрес вида "host:port".
type ServerAddress string

// RPCResponse содержит результат обработки RPC. При ошибке поле Reply
// может быть заполнено вместе с Error, поэтому сначала проверяют Error.
// При успешном обмене Reply указывает на структуру ответа, в которой
// узел сообщает, например, об отказе в голосовании или конфликте журналов.
type RPCResponse struct {
	Reply any
	Error error
}

// RPC представляет входящий запрос. Поле Command содержит указатель
// на аргументы запроса. По их типу выбирается обработчик. Для
// InstallSnapshot поле Reader содержит поток данных снимка,
// для остальных запросов оно равно nil.
//
// Для каждого запроса транспорт создаёт канал RespChan с буфером
// на один ответ. Обработчик отправляет в него ровно один RPCResponse.
// Транспорт может прекратить ожидание до получения ответа при остановке
// или истечении лимита времени.
type RPC struct {
	Command  any
	Reader   io.Reader
	RespChan chan<- RPCResponse
}

// AppendPipeline позволяет отправить несколько запросов AppendEntries
// подряд и получить ответы через Consumer. Оба транспорта возвращают
// ErrNotImplemented при вызове AppendEntriesPipeline.
type AppendPipeline interface {
	AppendEntries(AppendEntriesArgs) (AppendEntriesReply, error)
	Consumer() <-chan RPCResponse
	Close() error
}

// Transport обеспечивает обмен RPC между узлами Raft. Методы можно
// вызывать из нескольких горутин. Отправитель ждёт ответа или ошибки
// в пределах времени, которое задаёт реализация транспорта.
//
// Метод Close определён в интерфейсе raft.TransportManager. При остановке
// транспорта канал входящих запросов Consumer остаётся открытым.
// Получатель прекращает чтение по собственному сигналу остановки.
//
// После остановки внутрипроцессный транспорт возвращает ErrRaftShutdown
// при отправке обычных RPC. TCP-транспорт может вернуть ошибку поиска
// соседа или сетевого обмена. Consumer и LocalAddr по-прежнему возвращают
// канал и локальный адрес. SetHeartbeatHandler устанавливает обработчик
// пульса без возврата ошибки.
type Transport interface {
	// Consumer возвращает небуферизированный канал входящих RPC (cap == 0).
	// ConsensusModule читает из него в горутине runRPCReader.
	//
	// Канал не закрывается при Close() — горутина выходит по shutdownCh.
	// Каждое сообщение в канале — один RPC-запрос. RespChan одноразовый.
	Consumer() <-chan RPC

	// AppendEntries отправляет AppendEntries RPC узлу peerID.
	//
	// Возвращает:
	//   - транспортную ошибку при недоступности peer (ErrNotReachable,
	//     ErrRaftShutdown, ErrEnqueueTimeout);
	//   - логическую ошибку Raft (term выше, conflict) — в reply, err == nil.
	//
	// После Close() возвращает ErrRaftShutdown.
	AppendEntries(ServerID, AppendEntriesArgs) (AppendEntriesReply, error)

	// RequestVote отправляет RequestVote RPC узлу peerID.
	//
	// Семантика ошибок аналогична AppendEntries.
	RequestVote(ServerID, RequestVoteArgs) (RequestVoteReply, error)

	// RequestPreVote отправляет PreVote RPC узлу peerID.
	// В текущей реализации возвращает ErrNotImplemented.
	RequestPreVote(ServerID, RequestPreVoteArgs) (RequestPreVoteReply, error)

	// TimeoutNow отправляет TimeoutNow RPC узлу peerID.
	// Лидер вызывает этот RPC при graceful leadership transfer,
	// предписывая целевому узлу начать немедленные выборы.
	TimeoutNow(ServerID, TimeoutNowRequest) (TimeoutNowResponse, error)

	// InstallSnapshot отправляет снимок узлу peerID. Данные снимка
	// передаются из data (io.Reader); размер задаётся полем DataSize запроса.
	// Вызывается лидером при передаче снимка соседу, отставшему за границу
	// доступного журнала.
	//
	// Возвращает:
	//   - транспортную ошибку при недоступности peer (ErrNotReachable,
	//     ErrRaftShutdown, ErrEnqueueTimeout);
	//   - логическую ошибку Raft (терм выше) — в reply, err == nil.
	//     Success отражает результат установки снимка на узле-получателе.
	//
	// После Close() возвращает ErrRaftShutdown.
	InstallSnapshot(ServerID, InstallSnapshotRequest, io.Reader) (InstallSnapshotResponse, error)

	// AppendEntriesPipeline возвращает конвейер для AppendEntries.
	// В текущей реализации возвращает ErrNotImplemented.
	AppendEntriesPipeline(ServerID) (AppendPipeline, error)

	// SetHeartbeatHandler устанавливает обработчик heartbeat-сообщений.
	// Вызывается, когда лидер отправляет пустые AppendEntries для
	// поддержания лидерства. Позволяет оптимизировать heartbeat,
	// минуя полный цикл через runRPCReader.
	SetHeartbeatHandler(func(RPC))

	// LocalAddr возвращает локальный адрес транспорта.
	// Для InmemTransport — произвольное имя (например "raft-0").
	// Для TCPTransport — строка вида "host:port".
	LocalAddr() ServerAddress
}
