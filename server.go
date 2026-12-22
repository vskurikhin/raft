package raft

import (
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// TransportManager расширяет [Transport] методами управления адресами
// соседей и закрытия транспорта. Этот интерфейс реализует TCPTransport
// из пакета pkg/raft/transp.
type TransportManager interface {
	Transport
	Connect(peerID ServerID, addr string)
	Disconnect(peerID ServerID)
	DisconnectAll()
	Close()
}

// Server объединяет транспорт и [ConsensusModule] в одном узле Raft.
// Сервер создают через [New] и запускают методом [Server.Serve].
// Для остановки узла и закрытия транспорта служит [Server.Shutdown].
type Server struct {
	mu               sync.Mutex
	shutdownOnce     sync.Once
	recoveryBusy     atomic.Bool
	recoveryRevision func() (string, bool)

	fsm           FSM
	snapshotStore SnapshotStore
	storage       LogStorage

	cm        *ConsensusModule
	transport TransportManager

	// disableStatsOutput — выбор вывода периодической статистики из Config;
	// передаётся CM при создании и далее неизменен.
	disableStatsOutput   bool
	requireAtomicStorage bool

	peerIds  []int
	serverID int

	ready <-chan any
	quit  chan any

	snapshotInterval  time.Duration
	snapshotThreshold int

	// Временные параметры узла (см. TimerConfig): копируются из Config
	// и применяются к ConsensusModule в Serve.
	applyBatchInterval time.Duration
	heartbeatTimeout   time.Duration
	reelectionTimeout  time.Duration
	tickerTimeout      time.Duration
}

// Config — конфигурация для создания нового сервера Raft.
type Config struct {
	// ApplyBatchInterval — интервал батча применения записей к FSM
	// (0 = умолчание).
	ApplyBatchInterval time.Duration

	// DisableStatsOutput отключает вывод периодической статистики
	// ConsensusModule (латентность, счётчики Raft, PersistV2), не прекращая
	// сбор метрик. false (нулевое значение) сохраняет вывод для
	// существующих конфигураций.
	DisableStatsOutput bool

	Fsm FSM

	// HeartbeatTimeout — период пульса лидера (0 = умолчание).
	HeartbeatTimeout time.Duration

	PeerAddresses map[int]net.Addr
	PeerIds       []int
	ServerID      int

	// ReelectionTimeout — база тайм-аута выборов (0 = умолчание).
	ReelectionTimeout time.Duration

	// RequireAtomicStorage требует совместного сохранения метаданных и журнала.
	// Прежние данные требуют явной миграции. Существующее атомарное состояние
	// выбирает этот режим независимо от флага. Снимки доступны при настроенном
	// SnapshotStore, поддерживающем ManagedSnapshotStore.
	RequireAtomicStorage bool

	// SnapshotInterval — интервал проверки необходимости снимка
	// (0 = дефолт конструктора).
	SnapshotInterval time.Duration

	// SnapshotStore — хранилище снимков. Если nil, снимки отключены.
	SnapshotStore SnapshotStore

	// SnapshotThreshold — минимальное количество записей после последнего
	// снимка, при котором создаётся новый снимок (0 = дефолт конструктора).
	SnapshotThreshold int

	// Storage — постоянное хранилище состояния узла с операциями журнала.
	Storage LogStorage

	// TickerTimeout — такт тикера выборов (0 = умолчание).
	TickerTimeout time.Duration

	// Transport — транспорт с адресной книгой соседей и закрытием,
	// создаётся вызывающим и передаётся в Server.
	Transport TransportManager
}

// New создаёт сервер Raft с конфигурацией cfg и каналом готовности ready.
// Если cfg.Transport равен nil или содержит типизированный nil,
// функция вызывает panic.
func New(cfg *Config, ready <-chan any) *Server {
	if IsNilInterface(cfg.Transport) {
		panic("raft: Config.Transport is nil or typed nil: the transport must be created and passed by the caller")
	}
	s := &Server{
		applyBatchInterval:   cfg.ApplyBatchInterval,
		disableStatsOutput:   cfg.DisableStatsOutput,
		fsm:                  cfg.Fsm,
		heartbeatTimeout:     cfg.HeartbeatTimeout,
		peerIds:              cfg.PeerIds,
		quit:                 make(chan any),
		ready:                ready,
		reelectionTimeout:    cfg.ReelectionTimeout,
		requireAtomicStorage: cfg.RequireAtomicStorage,
		serverID:             cfg.ServerID,
		snapshotInterval:     cfg.SnapshotInterval,
		snapshotStore:        cfg.SnapshotStore,
		snapshotThreshold:    cfg.SnapshotThreshold,
		storage:              cfg.Storage,
		tickerTimeout:        cfg.TickerTimeout,
		transport:            cfg.Transport,
	}
	return s
}

// Serve создаёт [ConsensusModule] и применяет временные параметры.
// Если задано хранилище SnapshotStore, метод также настраивает снимки.
// Нулевые и отрицательные интервалы и порог создания снимка заменяются
// значениями по умолчанию. При ошибке проверки временных параметров
// метод завершает процесс.
func (s *Server) Serve() {
	s.cm = newConsensusModule(
		cmConfig{disableStatsOutput: s.disableStatsOutput, requireAtomicStorage: s.requireAtomicStorage},
		s.serverID, s.peerIds, s.transport, s.storage, s.fsm, s.ready, s.snapshotStore,
	)

	// Применение временных параметров из конфигурации сразу после создания
	// CM и до закрытия ready — CM ещё не участвует в выборах. Нормализация
	// «<= 0 → умолчание» выполняется безусловно, вне зависимости от того,
	// включены ли снимки. Сеттер — единая точка записи временных полей.
	heartbeat := s.heartbeatTimeout
	if heartbeat <= 0 {
		heartbeat = DefaultHeartbeatTimeout
	}
	ticker := s.tickerTimeout
	if ticker <= 0 {
		ticker = DefaultTickerTimeout
	}
	reelection := s.reelectionTimeout
	if reelection <= 0 {
		reelection = DefaultReelectionTimeout
	}
	applyBatch := s.applyBatchInterval
	if applyBatch <= 0 {
		applyBatch = DefaultApplyBatchInterval
	}

	// Защитная проверка программного входа: эффективные значения после
	// нормализации обязаны проходить валидацию. При нарушении — стратегия
	// немедленного отказа (log.Fatalf) по прецеденту конструктора CM.
	if err := ValidateTiming(TimerConfig{
		ApplyBatch: applyBatch,
		Heartbeat:  heartbeat,
		Reelection: reelection,
		Ticker:     ticker,
	}); err != nil {
		log.Fatalf("raft: Serve: invalid timing configuration: %v", err)
	}

	s.cm.setTimerConfig(TimerConfig{
		ApplyBatch: applyBatch,
		Heartbeat:  heartbeat,
		Reelection: reelection,
		Ticker:     ticker,
	})

	// Применение параметров снимков из конфигурации сразу после создания
	// CM и до закрытия ready — CM ещё не участвует в выборах.
	// Выполняется только при включённых снимках (snapshotStore != nil);
	// нулевые и отрицательные значения заменяются дефолтами конструктора.
	// Сеттер — единая точка записи параметров снимков; сигнал snapshotCh
	// безопасен (shouldSnapshot — фильтр) и лишь ускоряет применение нового
	// интервала.
	if s.snapshotStore != nil {
		interval := s.snapshotInterval
		if interval <= 0 {
			interval = DefaultSnapshotInterval
		}
		threshold := s.snapshotThreshold
		if threshold <= 0 {
			threshold = DefaultSnapshotThreshold
		}
		s.cm.SetSnapshotConfig(threshold, _defaultTrailingLogs, interval)
	}
}

// Apply передаёт команду в Raft и возвращает [ApplyFuture].
// Модуль копирует данные команды до записи в журнал, поэтому после
// возврата из Apply вызывающий код может менять исходный буфер.
func (s *Server) Apply(cmd []byte, timeout time.Duration) ApplyFuture {
	return s.cm.Apply(cmd, timeout)
}

// ConnectToPeerWithTimeout передаёт транспорту адрес соседа.
// TCPTransport устанавливает соединение при первом RPC.
// Параметр времени ожидания сохранён для совместимости и не используется.
func (s *Server) ConnectToPeerWithTimeout(peerID int, addr net.Addr, _ time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.transport.Connect(ServerID(peerID), addr.String())
	return nil
}

// ConnectToPeer передаёт транспорту адрес соседа.
func (s *Server) ConnectToPeer(peerID int, addr net.Addr) error {
	return s.ConnectToPeerWithTimeout(peerID, addr, 0)
}

// DisconnectPeer удаляет адрес соседа из транспорта.
// В TCPTransport свободные соединения с этим адресом остаются в пуле.
func (s *Server) DisconnectPeer(peerID int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.transport.Disconnect(ServerID(peerID))
	return nil
}

// DisconnectAll удаляет адреса всех соседей из транспорта.
// В TCPTransport пул соединений сохраняется.
func (s *Server) DisconnectAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.transport.DisconnectAll()
}

// GetListenAddr возвращает адрес, на котором слушает транспорт,
// либо nil, если адрес не удалось разобрать как TCP-адрес.
func (s *Server) GetListenAddr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	addr, err := net.ResolveTCPAddr("tcp", string(s.transport.LocalAddr()))
	if err != nil {
		return nil
	}
	return addr
}

// IsLeader проверяет, является ли сервер лидером.
func (s *Server) IsLeader() bool {
	_, _, isLeader := s.cm.Report()
	return isLeader
}

// VerifyLeader запрашивает подтверждение лидерства кворумом голосующих
// узлов текущей конфигурации. Возвращает [Future] для ожидания результата.
// Если узел утратил лидерство, проверка завершается с ошибкой.
func (s *Server) VerifyLeader() Future {
	return s.cm.VerifyLeader()
}

// Shutdown останавливает модуль Raft и ждёт завершения его горутин,
// затем закрывает транспорт и канал quit. Повторные вызовы безопасны.
func (s *Server) Shutdown() {
	s.shutdownOnce.Do(func() {
		s.cm.Stop()
		s.mu.Lock()
		defer s.mu.Unlock()
		s.transport.Close()
		close(s.quit)
	})
}
