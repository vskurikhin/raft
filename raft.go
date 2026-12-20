package raft

import (
	"errors"
	"fmt"
	"log"
	"os"
	"sync/atomic"
	"time"
)

const (
	// DefaultApplyBatchInterval задаёт, как часто лидер по умолчанию
	// проверяет, остались ли зафиксированные записи для применения.
	// Эта проверка дополняет обработку уведомлений из commitCh.
	DefaultApplyBatchInterval = 50 * time.Millisecond

	// DefaultHeartbeatTimeout — период пульса лидера по умолчанию.
	DefaultHeartbeatTimeout = 33 * time.Millisecond

	// DefaultReelectionTimeout задаёт базовое время ожидания выборов.
	// Узел выбирает лимит от базового до удвоенного базового значения
	// с шагом 1 мс, исключая верхнюю границу. По умолчанию это 750–1499 мс,
	// что больше интервала проверки кворума (400 мс).
	DefaultReelectionTimeout = 750 * time.Millisecond

	// DefaultTickerTimeout — интервал проверки таймера выборов по умолчанию.
	DefaultTickerTimeout = 20 * time.Millisecond

	// LeaktestBudget задаёт время ожидания завершения горутин в тестах.
	// Оно на 100 мс больше максимального из лимитов времени RPC
	// для TCP и транспорта в памяти.
	LeaktestBudget = 600 * time.Millisecond

	// _batchApplyBuffer задаёт вместимость канала fsmMutateCh в группах
	// записей. Если канал заполнен, отправитель ждёт свободного места
	// или остановки узла.
	_batchApplyBuffer = 1024

	// _defaultCheckQuorumTimeout задаёт срок, в течение которого лидер
	// учитывает ответы голосующих узлов. Если при очередной проверке
	// кворума нет, лидер становится ведомым.
	//
	// Лидер проверяет кворум по сигналу таймера пульса. При настройках
	// по умолчанию потерю кворума можно обнаружить за 400 мс плюс один
	// период пульса (33 мс). Задержка обработки сигнала может увеличить
	// это расчётное время (433 мс).
	_defaultCheckQuorumTimeout = 2 * _defaultTCPRPCTimeout

	// DefaultSnapshotInterval задаёт, как часто узел по умолчанию
	// проверяет, нужен ли снимок. Сигнал из snapshotCh позволяет
	// выполнить проверку раньше.
	DefaultSnapshotInterval = 3 * time.Second

	// DefaultSnapshotThreshold — порог для запроса нового снимка по умолчанию.
	// Узел запрашивает снимок, если разность индексов последней записи журнала
	// и последнего снимка не меньше порога.
	DefaultSnapshotThreshold = 1024

	// _defaultTakeSnapshotTimeout ограничивает ожидание отправки запроса
	// в fsmSnapshotCh. После приёма запроса этот лимит не распространяется
	// на создание и сохранение снимка.
	_defaultTakeSnapshotTimeout = 30 * time.Second

	// _defaultTrailingLogs задаёт число записей перед индексом снимка,
	// которые по умолчанию сохраняются при сжатии журнала. По ним
	// отстающий ведомый может догнать лидера без передачи снимка.
	_defaultTrailingLogs = 128

	// _leaderBatchSize ограничивает число команд, которые лидер забирает
	// из applyCh перед одним вызовом dispatchLogs.
	_leaderBatchSize = 256

	// _maxApplyBatchSize ограничивает число записей в одной группе,
	// которую processLogs передаёт через fsmMutateCh.
	_maxApplyBatchSize = 512

	// _maxSnapshotDataSize ограничивает размер данных снимка
	// в запросе InstallSnapshot. Допустимы размеры от 1 байта до 1 ГиБ
	// включительно.
	_maxSnapshotDataSize = 1 << 30

	// _maxUncommittedEntries ограничивает число незафиксированных записей
	// при приёме команд клиентов. Команды сверх предела отклоняются
	// с ошибкой ErrTooManyUncommittedEntries. Служебные записи LogNoop
	// и изменения конфигурации добавляются без этой проверки.
	_maxUncommittedEntries = 4096

	// _verifyChBuffer — вместимость очереди запросов VerifyLeader.
	// Запросы обрабатывает цикл лидера. Если очередь заполнена,
	// VerifyLeader ждёт свободного места или остановки узла.
	_verifyChBuffer = 64
)

// Границы допустимых значений временных параметров узла. Все границы
// выражены целым числом миллисекунд и используются функцией ValidateTiming.
const (
	// MinHeartbeatTimeout — минимальный период пульса лидера.
	MinHeartbeatTimeout = 5 * time.Millisecond
	// MaxHeartbeatTimeout — максимальный период пульса лидера.
	// За время проверки кворума должно укладываться не менее четырёх
	// периодов пульса.
	//nolint:durationcheck // целочисленное округление вниз до целых мс (⌊400/4⌋ = 100)
	MaxHeartbeatTimeout = _defaultCheckQuorumTimeout / 4 / time.Millisecond * time.Millisecond

	// MinTickerTimeout — минимальный интервал проверки таймера выборов.
	MinTickerTimeout = 1 * time.Millisecond
	// MaxTickerTimeout — максимальный интервал проверки таймера выборов.
	MaxTickerTimeout = 1000 * time.Millisecond

	// MinReelectionTimeout — минимальное базовое время ожидания выборов.
	// Оно вчетверо больше верхней границы случайной задержки PreVote.
	MinReelectionTimeout = 4 * _preVoteJitterMs * time.Millisecond
	// MaxReelectionTimeout — максимальное базовое время ожидания выборов.
	// При базе 30 с выбранный случайным образом лимит меньше 60 с.
	MaxReelectionTimeout = 30000 * time.Millisecond

	// MinApplyBatchInterval — минимальный интервал между дополнительными
	// проверками наличия записей для применения.
	MinApplyBatchInterval = 1 * time.Millisecond
	// MaxApplyBatchInterval — максимальный интервал между дополнительными
	// проверками наличия записей для применения.
	MaxApplyBatchInterval = 5000 * time.Millisecond
)

// TimerConfig задаёт временные параметры узла Raft.
// Перед вызовом ValidateTiming метод Server.Serve заменяет
// неположительные значения из Config значениями по умолчанию.
type TimerConfig struct {
	// ApplyBatch — интервал батча применения записей к FSM.
	ApplyBatch time.Duration
	// Heartbeat — период пульса лидера.
	Heartbeat time.Duration
	// Reelection — база тайм-аута выборов.
	Reelection time.Duration
	// Ticker — такт тикера выборов.
	Ticker time.Duration
}

// ValidateTiming проверяет, что каждый интервал выражен целым числом
// миллисекунд и входит в допустимый диапазон. Значение Reelection должно
// быть не меньше 10 × Heartbeat, Ticker — не больше Reelection / 10,
// а ApplyBatch — не больше Reelection.
// Функция объединяет все нарушения в одну ошибку. Значения по умолчанию
// не подставляются.
func ValidateTiming(tc TimerConfig) error {
	var errs []error
	check := func(ok bool, format string, args ...any) {
		if !ok {
			errs = append(errs, fmt.Errorf(format, args...))
		}
	}
	check(
		tc.Heartbeat >= MinHeartbeatTimeout && tc.Heartbeat <= MaxHeartbeatTimeout && tc.Heartbeat%time.Millisecond == 0,
		"heartbeat-timeout must be between %v and %v, got %v", MinHeartbeatTimeout, MaxHeartbeatTimeout, tc.Heartbeat,
	)
	check(
		tc.Ticker >= MinTickerTimeout && tc.Ticker <= MaxTickerTimeout && tc.Ticker%time.Millisecond == 0,
		"ticker-timeout must be between %v and %v, got %v", MinTickerTimeout, MaxTickerTimeout, tc.Ticker,
	)
	check(
		tc.Reelection >= MinReelectionTimeout && tc.Reelection <= MaxReelectionTimeout && tc.Reelection%time.Millisecond == 0,
		"reelection-timeout must be between %v and %v, got %v", MinReelectionTimeout, MaxReelectionTimeout, tc.Reelection,
	)
	check(
		tc.ApplyBatch >= MinApplyBatchInterval && tc.ApplyBatch <= MaxApplyBatchInterval && tc.ApplyBatch%time.Millisecond == 0,
		"apply-batch-interval must be between %v and %v, got %v", MinApplyBatchInterval, MaxApplyBatchInterval, tc.ApplyBatch,
	)
	check(
		tc.Reelection >= 10*tc.Heartbeat,
		"reelection-timeout must be at least 10x heartbeat-timeout: got %v vs heartbeat-timeout %v",
		tc.Reelection, tc.Heartbeat,
	)
	check(
		tc.Ticker <= tc.Reelection/10,
		"ticker-timeout must be at most reelection-timeout/10: got %v vs reelection-timeout %v",
		tc.Ticker, tc.Reelection,
	)
	check(
		tc.ApplyBatch <= tc.Reelection,
		"apply-batch-interval must not exceed reelection-timeout: got %v vs reelection-timeout %v",
		tc.ApplyBatch, tc.Reelection,
	)
	if len(errs) == 0 {
		return nil
	}
	return errors.Join(errs...)
}

// CommitEntry содержит данные, индекс и терм зафиксированной команды.
// При её применении CommitChannelFSM передаёт эту запись в канал фиксации.
type CommitEntry struct {
	// Data — готовые байты зафиксированной команды клиента.
	// Байты неизменяемы: потребитель может удерживать их,
	// а для изменения обязан создать собственную копию.
	Data []byte

	// Index — это индекс журнала, по которому была зафиксирована команда клиента.
	Index int

	// Term — это терм Raft, в котором была зафиксирована команда клиента.
	Term int
}

type CMState int

const (
	Follower CMState = iota
	PreCandidate
	Candidate
	Leader
	Dead
)

func (s CMState) String() string {
	switch s {
	case Follower:
		return "Follower"
	case PreCandidate:
		return "PreCandidate"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	case Dead:
		return "Dead"
	default:
		return "unreachable"
	}
}

// commitTuple объединяет запись журнала и связанный с ней объект
// logFuture, если он есть.
type commitTuple struct {
	log    *LogEntry
	future *logFuture
}

// configurationChangeFuture хранит запрос на изменение конфигурации
// кластера и позволяет дождаться результата и узнать индекс записи.
type configurationChangeFuture struct {
	deferError

	req      configurationChangeRequest
	index    int
	recovery *recoveryAdmission
}

var _ IndexFuture = (*configurationChangeFuture)(nil)

func (f *configurationChangeFuture) Index() int {
	return f.index
}

// cmConfig задаёт внутренние параметры создания ConsensusModule.
// При нулевом значении включён вывод периодической статистики
// и допускается хранилище без поддержки атомарного сохранения.
type cmConfig struct {
	requireAtomicStorage bool
	// disableStatsOutput отключает публикацию периодического отчёта,
	// не прекращая секундный сбор метрик.
	disableStatsOutput bool
}

// _statsProcessBase хранит время инициализации пакета в наносекундах
// с начала эпохи Unix. Для идентификации экземпляра ConsensusModule
// в статистике к этому времени прибавляется его порядковый номер
// в процессе.
var _statsProcessBase = uint64(time.Now().UnixNano())

// _statsInstanceSeq — счётчик созданных в процессе экземпляров CM.
var _statsInstanceSeq atomic.Uint64

// nextStatsInstance возвращает идентификатор очередного экземпляра CM.
func nextStatsInstance() uint64 {
	return _statsProcessBase + _statsInstanceSeq.Add(1)
}

// markConsensusModuleCreated отмечает создание модуля для трассировки.
// При каждом вызове заново читает RAFT_FORCE_MORE_REELECTION
// и обновляет признак принудительных перевыборов.
func markConsensusModuleCreated() {
	_traceCMCreated.Store(true)
	_forcedReelectionHook.Store(os.Getenv(forcedReelectionEnv) != "")
}

// initStatsConfig задаёт режим вывода статистики, время начала отсчёта
// и идентификатор экземпляра до запуска первой горутины.
func (cm *ConsensusModule) initStatsConfig(disableStatsOutput bool) {
	cm.disableStatsOutput = disableStatsOutput
	cm.statsStartedAt = time.Now()
	cm.statsInstance = nextStatsInstance()
}

// snapshotFrom возвращает первое хранилище из списка или nil,
// если список пуст либо первый элемент содержит nil.
func snapshotFrom(snapshots []SnapshotStore) SnapshotStore {
	if len(snapshots) == 0 || IsNilInterface(snapshots[0]) {
		return nil
	}
	return snapshots[0]
}

// initSnapshotConfig устанавливает начальные индекс и терм снимка в −1.
// При наличии хранилища задаёт параметры по умолчанию и создаёт каналы
// для запросов снимка. Вызывается до запуска горутин.
func (cm *ConsensusModule) initSnapshotConfig(snapshotStore SnapshotStore) {
	cm.cmState.lastSnapshotIndex = -1
	cm.cmState.lastSnapshotTerm = -1
	if snapshotStore == nil {
		return
	}
	cm.snapshotStore = snapshotStore
	cm.snapshotThreshold = DefaultSnapshotThreshold
	cm.snapshotInterval = DefaultSnapshotInterval
	cm.trailingLogs = _defaultTrailingLogs
	cm.snapshotCh = make(chan struct{}, 1)
	cm.fsmSnapshotCh = make(chan *reqSnapshotFuture)
}

// NewConsensusModule создаёт узел Raft и запускает его горутины.
// Узел ждёт сигнала из ready перед запуском таймера выборов.
// Для снимков используется только первое переданное хранилище.
//
// Если transport равен nil или содержит типизированный nil, конструктор
// завершает процесс с сообщением об ошибке. То же происходит при ошибке
// инициализации хранилища.
//
// Вывод периодической статистики включён. Для пустого хранилища
// и данных прежнего формата сохраняется режим совместимости.
// Потребовать атомарного сохранения можно через Config.RequireAtomicStorage
// при создании сервера.
func NewConsensusModule(
	id int,
	peerIds []int,
	transport Transport,
	storage LogStorage,
	fsm FSM,
	ready <-chan any,
	snapshots ...SnapshotStore,
) *ConsensusModule {
	return newConsensusModule(cmConfig{}, id, peerIds, transport, storage, fsm, ready, snapshots...)
}

// newConsensusModule создаёт модуль для NewConsensusModule и Server.Serve.
// Параметры хранилища и вывода статистики задаются до запуска горутин.
func newConsensusModule(
	cfg cmConfig,
	id int,
	peerIds []int,
	transport Transport,
	storage LogStorage,
	fsm FSM,
	ready <-chan any,
	snapshots ...SnapshotStore,
) *ConsensusModule {
	if IsNilInterface(transport) {
		log.Fatalln("raft: NewConsensusModule: transport is nil")
	}
	markConsensusModuleCreated()
	cm := new(ConsensusModule)
	cm.id = id
	cm.peerIds = append([]int(nil), peerIds...)
	cm.transport = transport
	cm.storage = storage
	cm.fsm = fsm
	// Выбор вывода и начало ряда периодического отчёта фиксируются
	// до первого goSpawn.
	cm.initStatsConfig(cfg.disableStatsOutput)
	// Канал для передачи зафиксированных записей в runFSM.
	// Ёмкость _batchApplyBuffer обеспечивает устойчивость к всплескам:
	// при массовой фиксации processLogs отправляет записи батчем без блокировки.
	cm.fsmMutateCh = make(chan []*commitTuple, _batchApplyBuffer)
	cm.fsmRestoreCh = make(chan *fsmRestoreRequest)
	cm.shutdownCh = make(chan struct{})
	cm.applyCh = make(chan *logFuture)
	// Канал для ReadIndex‑подтверждения лидерства.
	// Ёмкость 64 рассчитана на всплески нагрузки: при 10k RPS VerifyLeader не блокируется.
	cm.verifyCh = make(chan *verifyFuture, _verifyChBuffer)
	cm.leaderState.inflight = make(map[int]*logFuture)
	cm.commitCh = make(chan int, 1)
	cm.stepDown = make(chan struct{}, 1)
	cm.confChangeCh = make(chan *configurationChangeFuture, 1)
	cm.cmState.state = Follower
	cm.cmState.votedFor = -1
	cm.cmState.commitIndex = -1
	cm.cmState.lastApplied = -1
	cm.cmState.fsmAppliedIndex = -1
	cm.leaderState.leaderStartIndex = -1
	cm.cmState.lastLogIndex = -1
	cm.cmState.lastLogTerm = -1
	cm.leaderState.nextIndex = make(map[int]int)
	cm.leaderState.matchIndex = make(map[int]int)
	cm.leaderState.lastContact = make(map[int]time.Time)
	cm.checkQuorumTimeout = _defaultCheckQuorumTimeout
	// Временные параметры инициализируются умолчаниями безусловно, до
	// первого goSpawn; зависимые величины вычисляются от полей.
	cm.initTimerDefaults()
	cm.leaderState.inflightAE = make(map[int]*atomic.Bool)
	cm.cmState.termIndexMap = make(map[int]int)
	cm.cmState.electionTimerDone = make(chan struct{})
	cm.cmState.leaderLastContact = time.Time{}
	cm.cmState.leaderID = -1
	cm.leaderState.leadershipTransferCh = make(chan *leadershipTransferFuture, 1)
	// Служебный начальный период нового узла: первая отметка до первого
	// сохранения журнала. Свежий журнал создаётся полной заменой.
	// При восстановлении готового хранилища период отменяется в restoreData.
	cm.markLogRewriteDirtyLocked()
	cm.dirty.mark(dirtyCauseInitial, 0)
	// Инициализация полей для снимков.
	cm.initSnapshotConfig(snapshotFrom(snapshots))

	cm.setInitialConfiguration()
	cm.cmState.initialConfiguration = copySnapshotConfiguration(cm.cmState.configurations.latest)

	// Выбор режима и восстановление завершаются до запуска горутин.
	if err := cm.initStorage(cfg.requireAtomicStorage); err != nil {
		log.Fatalf("raft: storage initialization failed: %v", err)
	}
	// Установка начальной конфигурации, если она отсутствует
	// (первый запуск либо хранилище не содержит конфигурации).
	if len(cm.cmState.configurations.latest.ConfigServers) == 0 {
		cm.setInitialConfiguration()
	}
	cm.goSpawn(cm.runFSM)
	cm.goSpawn(cm.runRPCReader)

	if cm.snapshotStore != nil {
		cm.goSpawn(cm.runSnapshots)
	}
	cm.goSpawn(func() {
		<-ready
		cm.mu.Lock()
		cm.cmState.electionResetEvent = time.Now()
		cm.mu.Unlock()
		cm.runElectionTimer()
	})
	cm.goSpawn(func() { cm.stats(cm.shutdownCh) })

	return cm
}

func restoreData(cm *ConsensusModule) {
	cm.restoreFromStorage()
	// Восстановленный журнал уже сохранён на диске: незаписанные изменения отсутствуют.
	cm.clearLogDirtyLocked()
	// Служебный начальный период отменяется: постоянное состояние уже
	// восстановлено из хранилища и долговечно. Это не завершение периода
	// и не наблюдение «сохранено» — иначе нулевой возраст был бы
	// подменён мнимым сохранением.
	cm.dirty.cancelInitial()
	// Однопоточное восстановление FSM из снимка до запуска горутин.
	// Стратегия немедленного отказа: при невосстановимом состоянии узел
	// аварийно завершается с явной ошибкой, чтобы избежать молчаливой
	// потери подтверждённых данных.
	if err := cm.restoreFromSnapshotStore(); err != nil {
		log.Fatalf("raft: startup snapshot restore failed: %v", err)
	}
}

// checkRPCHeader возвращает ErrUnsupportedProtocol, если версия протокола
// в заголовке RPC отличается от ProtocolVersion.
func checkRPCHeader(rpc WithRPCHeader) error {
	header := rpc.GetRPCHeader()
	if header.ProtocolVersion != ProtocolVersion {
		return ErrUnsupportedProtocol
	}

	return nil
}

// quorumSize возвращает минимальное количество голосов для достижения кворума.
func quorumSize(voterCount int) int {
	return voterCount/2 + 1
}
