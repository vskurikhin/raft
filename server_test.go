package raft

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

var _ TransportManager = (*transp.TCPTransport)(nil)

func TestConfig(t *testing.T) {
	cfg := Config{
		PeerAddresses: map[int]net.Addr{1: nil, 2: nil},
		PeerIds:       []int{1, 2},
		ServerID:      0,
	}
	if cfg.ServerID != 0 {
		t.Fatalf("expected ServerID=0, got %d", cfg.ServerID)
	}
	if len(cfg.PeerIds) != 2 {
		t.Fatalf("expected 2 peers, got %d", len(cfg.PeerIds))
	}
}

// stubTransportManager — минимальная тестовая заглушка
// TransportManager для TestNewServer: без слушателя и горутин.
// Методы не вызываются — тест проверяет только присваивание полей
// в New; нулевые возвращаемые значения достаточны.
type stubTransportManager struct{}

func (stubTransportManager) Consumer() <-chan RPC { return nil }

func (stubTransportManager) AppendEntries(ServerID, AppendEntriesArgs) (AppendEntriesReply, error) {
	return AppendEntriesReply{}, nil
}

func (stubTransportManager) RequestVote(ServerID, RequestVoteArgs) (RequestVoteReply, error) {
	return RequestVoteReply{}, nil
}

func (stubTransportManager) RequestPreVote(ServerID, RequestPreVoteArgs) (RequestPreVoteReply, error) {
	return RequestPreVoteReply{}, nil
}

func (stubTransportManager) TimeoutNow(ServerID, TimeoutNowRequest) (TimeoutNowResponse, error) {
	return TimeoutNowResponse{}, nil
}

func (stubTransportManager) InstallSnapshot(ServerID, InstallSnapshotRequest, io.Reader) (InstallSnapshotResponse, error) {
	return InstallSnapshotResponse{}, nil
}

func (stubTransportManager) AppendEntriesPipeline(ServerID) (AppendPipeline, error) {
	return nil, nil
}

func (stubTransportManager) SetHeartbeatHandler(func(RPC)) {}
func (stubTransportManager) LocalAddr() ServerAddress      { return "" }
func (stubTransportManager) Connect(ServerID, string)      {}
func (stubTransportManager) Disconnect(ServerID)           {}
func (stubTransportManager) DisconnectAll()                {}
func (stubTransportManager) Close()                        {}

func TestNewServer(t *testing.T) {
	storage := store.NewMapStorage()
	commitChan := make(chan CommitEntry, 10)
	ready := make(chan any)

	s := New(&Config{
		Fsm:       NewCommitChannelFSM(commitChan),
		PeerIds:   []int{2, 3},
		ServerID:  1,
		Storage:   storage,
		Transport: stubTransportManager{},
	}, ready)

	if s.serverID != 1 {
		t.Fatalf("expected serverID=1, got %d", s.serverID)
	}
	if len(s.peerIds) != 2 {
		t.Fatalf("expected 2 peers, got %d", len(s.peerIds))
	}
}

// TestDefaultTCPRPCTimeoutBarrier проверяет, что TCPRPCTimeout
// и _defaultTCPRPCTimeout равны 200 мс, а интервал проверки кворума
// вдвое больше и составляет 400 мс.
func TestDefaultTCPRPCTimeoutBarrier(t *testing.T) {
	if TCPRPCTimeout != _defaultTCPRPCTimeout {
		t.Fatalf("TCPRPCTimeout = %v, want %v", TCPRPCTimeout, _defaultTCPRPCTimeout)
	}
	if _defaultTCPRPCTimeout != 200*time.Millisecond {
		t.Fatalf("_defaultTCPRPCTimeout = %v, want 200ms", _defaultTCPRPCTimeout)
	}
	if _defaultCheckQuorumTimeout != 400*time.Millisecond {
		t.Fatalf("_defaultCheckQuorumTimeout = %v, want 400ms", _defaultCheckQuorumTimeout)
	}
	if _defaultCheckQuorumTimeout != 2*_defaultTCPRPCTimeout {
		t.Fatalf("_defaultCheckQuorumTimeout = %v, want 2*_defaultTCPRPCTimeout = %v",
			_defaultCheckQuorumTimeout, 2*_defaultTCPRPCTimeout)
	}
}

// TestDefaultTimingBarrier проверяет временные параметры по умолчанию,
// включая интервал повторной отправки для подтверждения лидерства (24 мс)
// и задержки репликации после одной и пяти ошибок (66 и 1000 мс).
// В выборке electionTimeout допустимы только целые значения от 750 до 1499 мс.
func TestDefaultTimingBarrier(t *testing.T) {
	if DefaultHeartbeatTimeout != 33*time.Millisecond {
		t.Fatalf("DefaultHeartbeatTimeout = %v, want 33ms", DefaultHeartbeatTimeout)
	}
	if DefaultTickerTimeout != 20*time.Millisecond {
		t.Fatalf("DefaultTickerTimeout = %v, want 20ms", DefaultTickerTimeout)
	}
	if DefaultReelectionTimeout != 750*time.Millisecond {
		t.Fatalf("DefaultReelectionTimeout = %v, want 750ms", DefaultReelectionTimeout)
	}
	if DefaultApplyBatchInterval != 50*time.Millisecond {
		t.Fatalf("DefaultApplyBatchInterval = %v, want 50ms", DefaultApplyBatchInterval)
	}
	// Формула verify-перерассылки 8/11 на умолчании — ровно 24 мс.
	if DefaultHeartbeatTimeout*8/11 != 24*time.Millisecond {
		t.Fatalf("DefaultHeartbeatTimeout*8/11 = %v, want 24ms", DefaultHeartbeatTimeout*8/11)
	}
	// Задержка повторов на умолчании: 30·33 = 990 < 1000 мс, потолок
	// проходит через нижнее ограничение — точное сравнение.
	if got := replicationBackoffDelay(DefaultHeartbeatTimeout, 0); got != 0 {
		t.Fatalf("delay(DefaultHB, 0) = %v, want 0", got)
	}
	if got := replicationBackoffDelay(DefaultHeartbeatTimeout, 1); got != 66*time.Millisecond {
		t.Fatalf("delay(DefaultHB, 1) = %v, want 66ms", got)
	}
	if got := replicationBackoffDelay(DefaultHeartbeatTimeout, 5); got != 1000*time.Millisecond {
		t.Fatalf("delay(DefaultHB, 5) = %v, want exactly 1000ms", got)
	}
	// Выборка electionTimeout() на CM с умолчанием: диапазон [750; 1500) мс,
	// все значения кратны миллисекунде.
	cm := &ConsensusModule{}
	for i := 0; i < 1000; i++ {
		got := cm.electionTimeout()
		if got < 750*time.Millisecond || got >= 1500*time.Millisecond {
			t.Fatalf("electionTimeout() = %v вне диапазона [750ms, 1500ms) на выборке %d", got, i)
		}
		if got%time.Millisecond != 0 {
			t.Fatalf("electionTimeout() = %v не кратно миллисекунде на выборке %d", got, i)
		}
	}
}

// TestServeReelectionTimeoutNormalization проверяет, что Serve заменяет
// нулевое значение ReelectionTimeout на 750 мс и сохраняет явно заданное
// значение 430 мс.
func TestServeReelectionTimeoutNormalization(t *testing.T) {
	newServer := func(t *testing.T, reelection time.Duration) *Server {
		t.Helper()
		commitChan := make(chan CommitEntry)
		readerDone := make(chan any)
		go func() {
			defer close(readerDone)
			for range commitChan {
			}
		}()

		ready := make(chan any)
		transport, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{}, 0)
		if err != nil {
			t.Fatalf("NewTCPTransport: %v", err)
		}
		s := New(&Config{
			Fsm:               NewCommitChannelFSM(commitChan),
			PeerIds:           []int{},
			ReelectionTimeout: reelection,
			ServerID:          1,
			Storage:           store.NewMapStorage(),
			Transport:         transport,
		}, ready)
		s.Serve()
		close(ready)
		t.Cleanup(func() {
			s.Shutdown()
			close(commitChan)
			<-readerDone
		})
		return s
	}

	t.Run("zero config defaults to 750ms", func(t *testing.T) {
		s := newServer(t, 0)
		if s.cm.reelectionTimeout != DefaultReelectionTimeout {
			t.Fatalf("cm.reelectionTimeout = %v, want DefaultReelectionTimeout (%v)", s.cm.reelectionTimeout, DefaultReelectionTimeout)
		}
		if s.cm.reelectionTimeout != 750*time.Millisecond {
			t.Fatalf("cm.reelectionTimeout = %v, want 750ms", s.cm.reelectionTimeout)
		}
	})

	t.Run("explicit 430ms preserved", func(t *testing.T) {
		s := newServer(t, 430*time.Millisecond)
		if s.cm.reelectionTimeout != 430*time.Millisecond {
			t.Fatalf("cm.reelectionTimeout = %v, want 430ms", s.cm.reelectionTimeout)
		}
	})
}

// TestNewConsensusModuleReelectionTimeoutNormalization проверяет, что
// NewConsensusModule задаёт базовое время ожидания выборов 750 мс.
func TestNewConsensusModuleReelectionTimeoutNormalization(t *testing.T) {
	transport, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{}, 0)
	if err != nil {
		t.Fatalf("NewTCPTransport: %v", err)
	}
	ready := make(chan any)
	cm := NewConsensusModule(1, nil, transport, store.NewMapStorage(), NewCommitChannelFSM(make(chan CommitEntry, 8)), ready)
	close(ready)
	t.Cleanup(func() {
		cm.Stop()
		transport.Close()
	})

	cm.mu.Lock()
	got := cm.reelectionTimeout
	cm.mu.Unlock()
	if got != DefaultReelectionTimeout {
		t.Fatalf("cm.reelectionTimeout = %v, want DefaultReelectionTimeout (%v)", got, DefaultReelectionTimeout)
	}
	if got != 750*time.Millisecond {
		t.Fatalf("cm.reelectionTimeout = %v, want 750ms", got)
	}
}

// TestDefaultSnapshotBarrier проверяет параметры снимков по умолчанию.
// Интервал проверки равен 3 с, порог создания снимка — 1024 записи.
func TestDefaultSnapshotBarrier(t *testing.T) {
	if DefaultSnapshotInterval != 3*time.Second {
		t.Fatalf("DefaultSnapshotInterval = %v, want 3s", DefaultSnapshotInterval)
	}
	if DefaultSnapshotThreshold != 1024 {
		t.Fatalf("DefaultSnapshotThreshold = %d, want 1024", DefaultSnapshotThreshold)
	}
}

// TestServeStatsOutputConfig проверяет передачу DisableStatsOutput
// из Config в Server и ConsensusModule. При обоих значениях параметра
// модуль получает идентификатор экземпляра и время начала сбора статистики.
func TestServeStatsOutputConfig(t *testing.T) {
	tests := []struct {
		name    string
		disable bool
	}{
		{name: "default keeps output enabled", disable: false},
		{name: "explicitly disabled", disable: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			commitChan := make(chan CommitEntry)
			readerDone := make(chan any)
			go func() {
				defer close(readerDone)
				for range commitChan {
				}
			}()

			ready := make(chan any)
			transport, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{}, 0)
			if err != nil {
				t.Fatalf("NewTCPTransport: %v", err)
			}
			s := New(&Config{
				DisableStatsOutput: tc.disable,
				Fsm:                NewCommitChannelFSM(commitChan),
				PeerIds:            []int{},
				ServerID:           1,
				Storage:            store.NewMapStorage(),
				Transport:          transport,
			}, ready)
			if s.disableStatsOutput != tc.disable {
				t.Fatalf("Server.disableStatsOutput = %v, want %v", s.disableStatsOutput, tc.disable)
			}

			s.Serve()
			close(ready)
			t.Cleanup(func() {
				s.Shutdown()
				close(commitChan)
				<-readerDone
			})

			if s.cm.disableStatsOutput != tc.disable {
				t.Fatalf("CM.disableStatsOutput = %v, want %v", s.cm.disableStatsOutput, tc.disable)
			}
			if s.cm.statsInstance == 0 {
				t.Error("CM.statsInstance = 0, идентификатор экземпляра обязан быть установлен")
			}
			if s.cm.statsStartedAt.IsZero() {
				t.Error("CM.statsStartedAt не установлен: возраст отчёта не определён")
			}
		})
	}
}

// TestServeSnapshotConfig проверяет, что Serve применяет заданные
// SnapshotInterval и SnapshotThreshold, сохраняя значение trailingLogs
// по умолчанию.
func TestServeSnapshotConfig(t *testing.T) {
	commitChan := make(chan CommitEntry)
	readerDone := make(chan any)
	go func() {
		defer close(readerDone)
		for range commitChan {
		}
	}()

	ready := make(chan any)
	transport, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{}, 0)
	if err != nil {
		t.Fatalf("NewTCPTransport: %v", err)
	}
	s := New(&Config{
		Fsm:               NewCommitChannelFSM(commitChan),
		PeerIds:           []int{},
		ServerID:          1,
		SnapshotInterval:  5 * time.Second,
		SnapshotStore:     store.NewInmemSnapshot(),
		SnapshotThreshold: 100,
		Storage:           store.NewMapStorage(),
		Transport:         transport,
	}, ready)
	s.Serve()
	close(ready)
	t.Cleanup(func() {
		s.Shutdown()
		close(commitChan)
		<-readerDone
	})

	if s.cm.snapshotInterval != 5*time.Second {
		t.Fatalf("cm.snapshotInterval = %v, want 5s", s.cm.snapshotInterval)
	}
	if s.cm.snapshotThreshold != 100 {
		t.Fatalf("cm.snapshotThreshold = %d, want 100", s.cm.snapshotThreshold)
	}
	if s.cm.trailingLogs != _defaultTrailingLogs {
		t.Fatalf("cm.trailingLogs = %d, want %d", s.cm.trailingLogs, _defaultTrailingLogs)
	}
}

// TestServeSnapshotConfigZeros проверяет, что при нулевых значениях
// SnapshotInterval и SnapshotThreshold метод Serve использует
// DefaultSnapshotInterval и DefaultSnapshotThreshold.
func TestServeSnapshotConfigZeros(t *testing.T) {
	commitChan := make(chan CommitEntry)
	readerDone := make(chan any)
	go func() {
		defer close(readerDone)
		for range commitChan {
		}
	}()

	ready := make(chan any)
	transport, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{}, 0)
	if err != nil {
		t.Fatalf("NewTCPTransport: %v", err)
	}
	s := New(&Config{
		Fsm:           NewCommitChannelFSM(commitChan),
		PeerIds:       []int{},
		ServerID:      1,
		SnapshotStore: store.NewInmemSnapshot(),
		Storage:       store.NewMapStorage(),
		Transport:     transport,
	}, ready)
	s.Serve()
	close(ready)
	t.Cleanup(func() {
		s.Shutdown()
		close(commitChan)
		<-readerDone
	})

	if s.cm.snapshotInterval != DefaultSnapshotInterval {
		t.Fatalf("cm.snapshotInterval = %v, want %v", s.cm.snapshotInterval, DefaultSnapshotInterval)
	}
	if s.cm.snapshotThreshold != DefaultSnapshotThreshold {
		t.Fatalf("cm.snapshotThreshold = %d, want %d", s.cm.snapshotThreshold, DefaultSnapshotThreshold)
	}
}

// TestServeSnapshotConfigDisabled проверяет, что без SnapshotStore
// интервал и порог создания снимков в ConsensusModule остаются нулевыми,
// даже если в Config заданы положительные значения.
func TestServeSnapshotConfigDisabled(t *testing.T) {
	commitChan := make(chan CommitEntry)
	readerDone := make(chan any)
	go func() {
		defer close(readerDone)
		for range commitChan {
		}
	}()

	ready := make(chan any)
	transport, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{}, 0)
	if err != nil {
		t.Fatalf("NewTCPTransport: %v", err)
	}
	s := New(&Config{
		Fsm:               NewCommitChannelFSM(commitChan),
		PeerIds:           []int{},
		ServerID:          1,
		SnapshotInterval:  5 * time.Second,
		SnapshotThreshold: 100,
		Storage:           store.NewMapStorage(),
		Transport:         transport,
	}, ready)
	s.Serve()
	close(ready)
	t.Cleanup(func() {
		s.Shutdown()
		close(commitChan)
		<-readerDone
	})

	if s.cm.snapshotStore != nil {
		t.Fatalf("cm.snapshotStore = %v, want nil", s.cm.snapshotStore)
	}
	if s.cm.snapshotInterval != 0 {
		t.Fatalf("cm.snapshotInterval = %v, want 0 (setter not called)", s.cm.snapshotInterval)
	}
	if s.cm.snapshotThreshold != 0 {
		t.Fatalf("cm.snapshotThreshold = %d, want 0 (setter not called)", s.cm.snapshotThreshold)
	}
}
