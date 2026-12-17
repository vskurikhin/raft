package raft

import "github.com/vskurikhin/raft/pkg/raft/contract"

// Псевдонимы типов из пакета contract сохраняют публичный API пакета raft.
// Например, raft.ServerID и contract.ServerID обозначают один и тот же тип.
// Маркерные ошибки используются напрямую из пакета contract.

// Типы из contract/transport.go.
type (
	// Transport определяет способы обмена сообщениями между узлами Raft.
	Transport = contract.Transport
	// RPC — входящий запрос из канала Transport.Consumer.
	RPC = contract.RPC
	// RPCResponse содержит ответ на запрос или ошибку транспорта.
	RPCResponse = contract.RPCResponse
	// AppendPipeline — интерфейс конвейерной отправки AppendEntries.
	AppendPipeline = contract.AppendPipeline
	// ServerID — идентификатор сервера в кластере Raft.
	ServerID = contract.ServerID
	// ServerAddress — адрес сервера.
	ServerAddress = contract.ServerAddress
	// TimeoutNowRequest предписывает узлу немедленно начать выборы.
	TimeoutNowRequest = contract.TimeoutNowRequest
	// TimeoutNowResponse — ответ на TimeoutNowRequest.
	TimeoutNowResponse = contract.TimeoutNowResponse
	// InstallSnapshotRequest — запрос на установку снимка от лидера.
	InstallSnapshotRequest = contract.InstallSnapshotRequest
	// InstallSnapshotResponse — ответ на запрос установки снимка.
	InstallSnapshotResponse = contract.InstallSnapshotResponse
)

// Типы из contract/rpc.go.
type (
	// RPCHeader — общий заголовок для всех RPC-сообщений Raft.
	RPCHeader = contract.RPCHeader
	// WithRPCHeader — интерфейс получения RPCHeader из RPC-сообщения.
	WithRPCHeader = contract.WithRPCHeader
	// RequestVoteArgs — параметры запроса голоса RequestVote.
	RequestVoteArgs = contract.RequestVoteArgs
	// RequestVoteReply — ответ на запрос RequestVote.
	RequestVoteReply = contract.RequestVoteReply
	// RequestPreVoteArgs — параметры запроса предварительного голосования.
	RequestPreVoteArgs = contract.RequestPreVoteArgs
	// RequestPreVoteReply — ответ на запрос RequestPreVote.
	RequestPreVoteReply = contract.RequestPreVoteReply
	// AppendEntriesArgs — аргументы RPC AppendEntries.
	AppendEntriesArgs = contract.AppendEntriesArgs
	// AppendEntriesReply — ответ на запрос AppendEntries.
	AppendEntriesReply = contract.AppendEntriesReply
	// LogType — тип записи журнала.
	LogType = contract.LogType
	// LogEntry — запись журнала репликации Raft.
	LogEntry = contract.LogEntry
)

// Типы из contract/snapshot.go.
type (
	// SnapshotSink — получатель данных снимка.
	SnapshotSink = contract.SnapshotSink
	// SnapshotMeta — метаданные снимка.
	SnapshotMeta = contract.SnapshotMeta
)

// Типы из contract/configuration.go.
type (
	// ServerSuffrage определяет, участвует ли сервер в голосовании.
	ServerSuffrage = contract.ServerSuffrage
	// ConfigServer — один сервер в конфигурации кластера Raft.
	ConfigServer = contract.ConfigServer
	// Configuration — состав кластера Raft.
	Configuration = contract.Configuration
)

// Типы хранилищ журнала, состояния узла и снимков.
type (
	// AtomicStorage атомарно сохраняет журнал и постоянные метаданные узла.
	AtomicStorage   = contract.AtomicStorage
	PersistentState = contract.PersistentState
	StateWrite      = contract.StateWrite
	StateWriteMode  = contract.StateWriteMode
	// Storage — постоянное хранилище значений по ключу.
	Storage = contract.Storage
	// LogStorage — интерфейс хранилища журнала Raft.
	LogStorage = contract.LogStorage
	// LogWriteResult — результат операции записи журнала.
	LogWriteResult = contract.LogWriteResult
	// SnapshotStore — хранилище снимков Raft.
	SnapshotStore = contract.SnapshotStore
)

// Константы протокола, журнала, хранилища и состава кластера из пакета contract.
const (
	// ProtocolVersion — версия протокола Raft.
	ProtocolVersion = contract.ProtocolVersion
	// TCPRPCTimeout — предельное время обычного RPC по TCP.
	TCPRPCTimeout = contract.TCPRPCTimeout
	// ConnectionTCPRPCTimeout — предельное время на установку TCP‑соединения.
	ConnectionTCPRPCTimeout = contract.ConnectionTCPRPCTimeout
	// InstallSnapshotTimeout — исходное значение для расчёта предельного
	// времени передачи снимка с учётом его размера.
	InstallSnapshotTimeout = contract.InstallSnapshotTimeout

	// _defaultTCPRPCTimeout задаёт время ожидания RPC для расчёта
	// окна проверки кворума.
	_defaultTCPRPCTimeout = contract.TCPRPCTimeout

	LogCommand       = contract.LogCommand
	LogNoop          = contract.LogNoop
	LogConfiguration = contract.LogConfiguration

	KeepLog       = contract.KeepLog
	ReplaceSuffix = contract.ReplaceSuffix
	ReplaceLog    = contract.ReplaceLog

	Voter    = contract.Voter
	Nonvoter = contract.Nonvoter
)
