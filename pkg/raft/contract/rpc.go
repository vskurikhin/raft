package contract

import "time"

// ProtocolVersion задаёт версию протокола Raft (3). Обработчики
// AppendEntries, RequestVote, RequestPreVote и InstallSnapshot
// проверяют версию запроса. Обработчик TimeoutNow её не проверяет.
const ProtocolVersion = 3

// TCPRPCTimeout задаёт лимит времени по умолчанию для обычного RPC по TCP.
// От этой константы зависят предельное время без ответов от кворума
// (400 мс) и максимальный период пульса (100 мс). Настройки транспорта
// не меняют эти пределы.
const TCPRPCTimeout = 200 * time.Millisecond

// ConnectionTCPRPCTimeout задаёт лимит времени по умолчанию
// для установления TCP-соединения с соседом.
const ConnectionTCPRPCTimeout = 165 * time.Millisecond

// InstallSnapshotTimeout задаёт базовый лимит времени передачи снимка
// по TCP. По умолчанию он равен 310 мс.
//
// Отправитель умножает базовый лимит на max(1, DataSize / 262144),
// где частное равно числу полных блоков по 256 КиБ. Для снимков
// меньше 512 КиБ действует базовый лимит. При 512 КиБ он удваивается.
//
// Получатель применяет тот же множитель к большему из двух лимитов
// времени — для ответа на RPC и для передачи снимка. В этот срок входят
// ожидание в очереди, чтение снимка, обработка запроса и отправка ответа.
const InstallSnapshotTimeout = 310 * time.Millisecond

// RPCHeader — общий заголовок для всех RPC-сообщений Raft.
// Встраивается во все структуры аргументов и ответов RPC.
// Содержит версию протокола и идентификатор узла-отправителя.
type RPCHeader struct {
	ProtocolVersion int
	ServerID        int
}

// WithRPCHeader — интерфейс, позволяющий получить RPCHeader из RPC-сообщения.
type WithRPCHeader interface {
	GetRPCHeader() RPCHeader
}

// RequestVoteArgs содержит терм и идентификатор кандидата, а также
// индекс и терм последней записи его журнала. При передаче лидерства
// признак LeadershipTransfer позволяет получить голос, даже если
// получателю известен другой лидер. Остальные условия выдачи голоса
// сохраняются.
type RequestVoteArgs struct {
	RPCHeader

	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
	// LeadershipTransfer — true, если запрос голоса вызван TimeoutNow.
	// Позволяет bypass проверку "есть лидер" в RequestVote handler.
	LeadershipTransfer bool
}

func (r *RequestVoteArgs) GetRPCHeader() RPCHeader {
	return r.RPCHeader
}

type RequestVoteReply struct {
	RPCHeader

	Term        int
	VoteGranted bool
}

func (r *RequestVoteReply) GetRPCHeader() RPCHeader {
	return r.RPCHeader
}

// RequestPreVoteArgs содержит предложенный терм, индекс и терм последней
// записи журнала кандидата. Предварительное голосование не меняет
// текущий терм и ранее отданный голос и не требует записи на диск.
//
// Получатель проверяет право голоса отправителя по последней известной
// конфигурации. Предложенный терм должен быть не ниже текущего, а журнал
// кандидата — не старее журнала получателя. Если с последнего контакта
// с лидером прошло меньше интервала выборов, получатель отклоняет запросы
// от всех узлов, кроме этого лидера.
type RequestPreVoteArgs struct {
	RPCHeader

	Term         int
	LastLogIndex int
	LastLogTerm  int
}

func (r *RequestPreVoteArgs) GetRPCHeader() RPCHeader {
	return r.RPCHeader
}

// RequestPreVoteReply — ответ на RequestPreVote RPC.
type RequestPreVoteReply struct {
	RPCHeader

	Term        int
	VoteGranted bool
}

func (r *RequestPreVoteReply) GetRPCHeader() RPCHeader {
	return r.RPCHeader
}

// AppendEntriesArgs содержит терм и идентификатор лидера, записи
// журнала и индекс фиксации LeaderCommit. PrevLogIndex и PrevLogTerm
// задают индекс и терм записи, предшествующей передаваемым записям.
// Лидер может отправить пустой срез Entries в качестве пульса.
type AppendEntriesArgs struct {
	RPCHeader

	Term     int
	LeaderID int

	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

func (r *AppendEntriesArgs) GetRPCHeader() RPCHeader {
	return r.RPCHeader
}

type AppendEntriesReply struct {
	RPCHeader

	Term    int
	Success bool

	// Faster conflict resolution optimization (described near the end of section
	// 5.3 in the paper.)
	ConflictIndex int
	ConflictTerm  int
}

func (r *AppendEntriesReply) GetRPCHeader() RPCHeader {
	return r.RPCHeader
}

// LogType определяет тип записи журнала.
type LogType int

const (
	LogCommand LogType = iota
	LogNoop
	LogConfiguration
)

// LogEntry — запись реплицированного журнала Raft. Для LogCommand
// поле Data содержит байты команды в формате приложения, для
// LogConfiguration — конфигурацию кластера в формате gob.
// После публикации записи её данные доступны только для чтения.
type LogEntry struct {
	Index int
	Term  int
	Type  LogType
	Data  []byte
}
