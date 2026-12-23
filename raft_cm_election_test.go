package raft

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

// Стресс‑режим для тестирования выборов: если задана переменная окружения
// (имя — forcedReelectionEnv из производственного файла), функция
// electionTimeout() в трети случаев возвращает фиксированное значение
// DefaultReelectionTimeout. Это отключает рандомизацию таймаута, чтобы провоцировать
// одновременные попытки запуска выборов и проверять устойчивость алгоритма.
// Переменная читается один раз при создании CM и кэшируется в переменную
// пакета _forcedReelectionHook; тесты выставляют её с помощью setForcedReelectionHook.

const (
	// hookSamples — число измерений времени ожидания выборов в каждом режиме.
	hookSamples = 1000

	// wantHookedShare — минимальная допустимая доля базовых значений
	// в режиме принудительных перевыборов. При стандартных настройках
	// вероятность получить ровно 750 мс равна 1/3 + (2/3) × (1/750) ≈ 33,42 %.
	// Порог 20 % учитывает случайные колебания доли в выборке.
	wantHookedShare = 0.20

	// maxUnhookedShare — максимальная допустимая доля базовых значений
	// при обычном выборе времени ожидания. При базе 750 мс вероятность
	// нулевой добавки равна 1/750 ≈ 0,13 %, что существенно ниже порога 5 %.
	maxUnhookedShare = 0.05
)

// TestElectionTimeout_ForcedReelectionHook проверяет диапазон времени
// ожидания выборов и сравнивает долю базовых значений с порогами
// для обычного режима и режима принудительных перевыборов.
// В обоих случаях используется случайная выборка без запуска кластера.
func TestElectionTimeout_ForcedReelectionHook(t *testing.T) {
	// Переменная пакета _forcedReelectionHook — общее состояние, поэтому
	// тест остаётся serial (t.Parallel не используется).
	hooked := time.Duration(DefaultReelectionTimeout)

	// Порядок ветвей: сначала контрольная (хук выключен), затем с хуком.
	t.Run("hook disabled", func(t *testing.T) {
		setForcedReelectionHook(t, false)

		share := hookedShare(t, hooked)
		if share > maxUnhookedShare {
			t.Errorf(
				"без хука доля значений ровно %v = %.4f, want <= %.2f (матожидание 1/%d)",
				hooked, share, maxUnhookedShare, int(DefaultReelectionTimeout.Milliseconds()),
			)
		}
	})

	t.Run("hook enabled", func(t *testing.T) {
		setForcedReelectionHook(t, true)

		share := hookedShare(t, hooked)
		if share < wantHookedShare {
			t.Errorf(
				"с хуком доля значений ровно %v = %.4f, want >= %.2f (матожидание 1/3)",
				hooked, share, wantHookedShare,
			)
		}
	})
}

// setForcedReelectionHook задаёт режим принудительных перевыборов
// до завершения теста. Прежнее значение восстанавливается через t.Cleanup.
// Создание модуля заново считывает настройку из переменной окружения.
func setForcedReelectionHook(t *testing.T, enabled bool) {
	t.Helper()
	prev := _forcedReelectionHook.Load()
	_forcedReelectionHook.Store(enabled)
	t.Cleanup(func() {
		_forcedReelectionHook.Store(prev)
	})
}

// hookedShare проверяет диапазон каждого из hookSamples значений
// electionTimeout и возвращает долю значений, равных hooked.
func hookedShare(t *testing.T, hooked time.Duration) float64 {
	t.Helper()

	minTimeout := time.Duration(DefaultReelectionTimeout)
	maxTimeout := 2 * DefaultReelectionTimeout

	cm := &ConsensusModule{}
	exact := 0
	for i := 0; i < hookSamples; i++ {
		got := cm.electionTimeout()
		if got < minTimeout || got >= maxTimeout {
			t.Fatalf(
				"electionTimeout() = %v вне диапазона [%v, %v) на выборке %d",
				got, minTimeout, maxTimeout, i,
			)
		}
		if got == hooked {
			exact++
		}
	}
	return float64(exact) / float64(hookSamples)
}

// recordingVoteTransport сохраняет адресата и параметры последнего
// запроса RequestVote и подсчитывает вызовы. Остальные методы транспорта
// в тесте не используются.
type recordingVoteTransport struct {
	Transport
	peerID ServerID
	args   RequestVoteArgs
	calls  int
}

// RequestVote запоминает запрос и возвращает отказ с нулевым термом.
func (t *recordingVoteTransport) RequestVote(peerID ServerID, args RequestVoteArgs) (RequestVoteReply, error) {
	t.peerID = peerID
	t.args = args
	t.calls++
	return RequestVoteReply{Term: 0, VoteGranted: false}, nil
}

// newRequestVoteFromPeerTestCM создаёт кандидата с одним голосующим
// соседом. Тест задаёт разные значения терма выборов, индекса и терма
// последней записи, чтобы обнаружить перестановку аргументов.
func newRequestVoteFromPeerTestCM(transport Transport, term, lastLogIndex, lastLogTerm int) *ConsensusModule {
	cm := &ConsensusModule{
		id:         0,
		transport:  transport,
		storage:    store.NewMapStorage(),
		shutdownCh: make(chan struct{}),
		cmState: cmState{
			state:        Candidate,
			currentTerm:  term,
			votedFor:     0,
			lastLogIndex: lastLogIndex,
			lastLogTerm:  lastLogTerm,
			configurations: configurations{
				latest: Configuration{
					ConfigServers: []ConfigServer{
						{ID: 0, Suffrage: Voter},
						{ID: 1, Suffrage: Voter},
					},
				},
			},
		},
	}
	cm.cmState.log = make([]LogEntry, 0)
	return cm
}

// TestRequestVoteFromPeer_OutgoingArgs проверяет адресата и поля
// единственного запроса RequestVote при обычных выборах и при передаче
// лидерства. Ответ с нулевым термом оставляет узел кандидатом.
func TestRequestVoteFromPeer_OutgoingArgs(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	const (
		// savedCurrentTerm — терм выборов, отличный от нуля и от peerID.
		savedCurrentTerm = 5
		peerID           = 1
		voterCount       = 2
		// lastLogIndex/lastLogTerm — попарно различные и отличные от
		// peerID, voterCount и savedCurrentTerm, чтобы перестановка
		// параметров осталась замеченной.
		lastLogIndex = 7
		lastLogTerm  = 3
	)

	// Оба подслучая обязательны: передача лидерства и обычные выборы.
	subtests := []struct {
		name                 string
		isLeadershipTransfer bool
		wantLT               bool
	}{
		{name: "leadership transfer", isLeadershipTransfer: true, wantLT: true},
		{name: "обычные выборы", isLeadershipTransfer: false, wantLT: false},
	}

	for _, tc := range subtests {
		t.Run(tc.name, func(t *testing.T) {
			transport := &recordingVoteTransport{}
			cm := newRequestVoteFromPeerTestCM(transport, savedCurrentTerm, lastLogIndex, lastLogTerm)

			// Ожидаемые значения журнала читаем под cm.mu: lastLogIndexAndTermLocked
			// требует удержания блокировки (raft_cm_log.go:12).
			cm.mu.Lock()
			wantLastLogIndex, wantLastLogTerm := cm.lastLogIndexAndTermLocked()
			cm.mu.Unlock()

			var votesReceived atomic.Int32
			votesReceived.Store(1)

			cm.requestVoteFromPeer(peerID, savedCurrentTerm, voterCount, tc.isLeadershipTransfer, &votesReceived)

			// Общие утверждения обоих подслучаев (плетение параметров).
			if transport.calls != 1 {
				t.Fatalf("transport вызван %d раз, want 1", transport.calls)
			}
			if transport.peerID != ServerID(peerID) {
				t.Errorf("адресат = %v, want %v", transport.peerID, ServerID(peerID))
			}
			if transport.args.Term != savedCurrentTerm {
				t.Errorf("args.Term = %d, want %d", transport.args.Term, savedCurrentTerm)
			}
			if transport.args.CandidateID != cm.id {
				t.Errorf("args.CandidateID = %d, want %d", transport.args.CandidateID, cm.id)
			}
			if transport.args.RPCHeader.ServerID != cm.id {
				t.Errorf("args.RPCHeader.ServerID = %d, want %d", transport.args.RPCHeader.ServerID, cm.id)
			}
			if transport.args.RPCHeader.ProtocolVersion != ProtocolVersion {
				t.Errorf(
					"args.RPCHeader.ProtocolVersion = %d, want %d",
					transport.args.RPCHeader.ProtocolVersion, ProtocolVersion,
				)
			}
			if transport.args.LastLogIndex != wantLastLogIndex {
				t.Errorf("args.LastLogIndex = %d, want %d", transport.args.LastLogIndex, wantLastLogIndex)
			}
			if transport.args.LastLogTerm != wantLastLogTerm {
				t.Errorf("args.LastLogTerm = %d, want %d", transport.args.LastLogTerm, wantLastLogTerm)
			}
			if transport.args.LeadershipTransfer != tc.wantLT {
				t.Errorf(
					"args.LeadershipTransfer = %v, want %v",
					transport.args.LeadershipTransfer, tc.wantLT,
				)
			}
		})
	}
}
