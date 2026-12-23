package raft

import (
	"errors"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft/pkg/raft/contract"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

// --- Pre-Vote: защита от лишних выборов при сетевых сбоях (§4) ---
//
// Pre-Vote предотвращает нестабильность кластера, вызванную отключёнными
// узлами, которые инициируют выборы с более высоким term после
// переподключения. Перед увеличением currentTerm кандидат отправляет
// RequestPreVote всем голосующим и ждёт кворум. Только после этого
// запускаются настоящие выборы.

// TestPreVote_DisconnectedFollower_NoElection проверяет, что после
// изоляции ведомого лидер и терм в оставшейся части кластера
// не меняются за время ожидания выборов.
func TestPreVote_DisconnectedFollower_NoElection(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	lid, origTerm := h.CheckSingleLeader()

	// Отключаем один follower — он перестаёт получать heartbeat от лидера.
	otherID := (lid + 1) % 3
	h.DisconnectPeer(otherID)

	// keep: budgeted negative window — проверяется, что за целый
	// worst-case election timeout (_maxElectionTimeout = 2*_testReelectionTimeout)
	// отключённый узел НЕ увеличил term и не сменил лидера. Опрос
	// не доказывает отсутствия события — окно осознанно временное;
	// его уменьшение ослабило бы assert.
	// keep: timing — окно является предметом проверки в этом месте;
	// наблюдаемого признака состояния здесь нет.
	time.Sleep(_maxElectionTimeout)
	newLid, newTerm := h.CheckSingleLeader()
	if newLid != lid {
		t.Errorf("leader changed from %d to %d, want same", lid, newLid)
	}
	if newTerm != origTerm {
		t.Errorf("term changed from %d to %d, want same", origTerm, newTerm)
	}
}

// TestPreVote_CrashedLeader_NewElection проверяет, что при включённом
// PreVote после сбоя лидера оставшиеся узлы выбирают нового лидера.
func TestPreVote_CrashedLeader_NewElection(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	lid, _ := h.CheckSingleLeader()

	// Крашим лидера — теперь два follower'а должны выбрать нового.
	h.CrashPeer(lid)
	h.CheckNoLeader()

	// replace: позитивное ожидание — CheckSingleLeader сам опрашивает
	// состояние до _leaderElectionBudget (worst-case выборов), поэтому
	// отдельная фиксированная пауза не нужна.
	newLid, _ := h.CheckSingleLeader()
	if newLid == lid {
		t.Errorf("same leader after crash")
	}
}

// TestPreVote_MajorityPartition проверяет, что после изоляции одного
// из трёх узлов лидер остаётся в группе с кворумом, а терм не меняется.
func TestPreVote_MajorityPartition(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	lid, origTerm := h.CheckSingleLeader()

	// Отключаем один follower — он оказывается в minority partition.
	otherID := (lid + 1) % 3
	h.DisconnectPeer(otherID)

	// keep: budgeted negative window — за worst-case election timeout
	// (_maxElectionTimeout) minority не должен ни выиграть выборы,
	// ни увеличить term. Окно осознанно временное (см. выше).
	time.Sleep(_maxElectionTimeout)
	newLid, newTerm := h.CheckSingleLeader()
	if newLid == otherID {
		t.Errorf("minority node became leader, want majority")
	}
	majorityHasVote := (newLid == lid || newLid == (lid+2)%3)
	if !majorityHasVote {
		t.Errorf("leader %d not in majority", newLid)
	}
	// Term не должен вырасти — PreVote предотвращает выборы minority.
	if newTerm != origTerm {
		t.Errorf("term changed from %d to %d, want same", origTerm, newTerm)
	}
}

// TestPreVote_ReconnectStable проверяет, что после пяти отключений
// и повторных подключений ведомого терм кластера остаётся прежним.
func TestPreVote_ReconnectStable(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	lid, origTerm := h.CheckSingleLeader()

	otherID := (lid + 1) % 3
	for range 5 {
		h.DisconnectPeer(otherID)

		h.CheckSingleLeader()

		h.ReconnectPeer(otherID)

		h.CheckSingleLeader()
	}

	_, newTerm := h.CheckSingleLeader()
	if newTerm != origTerm {
		t.Errorf("term changed from %d to %d after reconnect cycles", origTerm, newTerm)
	}
}

// TestPreVote_Disabled проверяет, что при отключённом PreVote
// терм изолированного ведомого становится выше исходного терма лидера.
func TestPreVote_Disabled(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	// Pre‑Vote отключается на всех узлах кластера через опцию Harness
	// до вызова close(ready) — то есть до запуска фоновых горутин.
	// После старта любые изменения конфигурации запрещены.
	// Значение DefaultTickerTimeout = 20мс гарантирует, что первый тик
	// таймера выборов не сработает раньше установленного момента.
	h := NewHarnessWithOptions(t, 3, DisablePreVote())
	defer h.Shutdown()

	lid, origTerm := h.CheckSingleLeader()

	// Отключаем один follower — в классическом Raft он начнёт выборы
	// и увеличит term при каждом election timeout.
	otherID := (lid + 1) % 3
	h.DisconnectPeer(otherID)

	// replace: позитивное ожидание — poll GetTerm с дедлайном вместо
	// фиксированной паузы. В классическом Raft отключённый узел
	// увеличивает term на каждом election timeout.
	deadline := time.Now().Add(_commitBudgetAfterFailover)
	disconnectedTerm := h.GetTerm(otherID)
	for disconnectedTerm <= origTerm {
		if !time.Now().Before(deadline) {
			t.Fatalf("disconnected node term = %d, want > %d within %v",
				disconnectedTerm, origTerm, _commitBudgetAfterFailover)
		}
		time.Sleep(_pollInterval)
		disconnectedTerm = h.GetTerm(otherID)
	}
}

// mockPreVoteGrant отвечает на RequestPreVote согласием с термом peerTerm.
// На RequestVote возвращает пустой ответ, чтобы кандидат не выиграл выборы.
type mockPreVoteGrant struct {
	Transport
	peerTerm int
}

func (m *mockPreVoteGrant) RequestPreVote(_ ServerID, _ RequestPreVoteArgs) (RequestPreVoteReply, error) {
	return RequestPreVoteReply{
		RPCHeader: RPCHeader{
			ProtocolVersion: ProtocolVersion,
			ServerID:        1,
		},
		Term:        m.peerTerm,
		VoteGranted: true,
	}, nil
}

func (m *mockPreVoteGrant) RequestVote(_ ServerID, _ RequestVoteArgs) (RequestVoteReply, error) {
	return RequestVoteReply{}, nil
}

// TestPreVote_CandidateRetry проверяет, что кандидат после успешного
// повторного голосования PreVote начинает выборы в следующем терме.
// Без голоса соседа узел остаётся кандидатом.
func TestPreVote_CandidateRetry(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	cm := &ConsensusModule{
		id:         0,
		transport:  &mockPreVoteGrant{peerTerm: 2},
		storage:    store.NewMapStorage(),
		shutdownCh: make(chan struct{}),
		cmState: cmState{
			state:              Candidate,
			currentTerm:        2,
			votedFor:           0,
			electionResetEvent: time.Now(),
			electionTimerDone:  make(chan struct{}),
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
	defer close(cm.shutdownCh)

	done := make(chan struct{})
	go func() {
		cm.runPreCandidate()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("runPreCandidate did not return")
	}

	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.cmState.currentTerm != 3 {
		t.Fatalf("candidate retry did not start new election: term=%d, want 3", cm.cmState.currentTerm)
	}
	if cm.cmState.state != Candidate {
		t.Fatalf("state=%v after retry, want Candidate at new term", cm.cmState.state)
	}
}

// newPreVoteTestCM создаёт узел с одним голосующим соседом для вызова
// runPreCandidate. При переходе в состояние ведомого запускается таймер
// выборов, поэтому до проверки утечек горутин нужно закрыть cm.shutdownCh.
func newPreVoteTestCM(transport Transport, term int) *ConsensusModule {
	cm := &ConsensusModule{
		id:         0,
		transport:  transport,
		storage:    store.NewMapStorage(),
		shutdownCh: make(chan struct{}),
		cmState: cmState{
			state:              Follower,
			currentTerm:        term,
			votedFor:           -1,
			electionResetEvent: time.Now(),
			electionTimerDone:  make(chan struct{}),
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

// runPreCandidateOnce запускает runPreCandidate в отдельной горутине и ждёт
// её завершения. Возвращает длительность перехода.
func runPreCandidateOnce(t *testing.T, cm *ConsensusModule) time.Duration {
	t.Helper()
	done := make(chan struct{})
	start := time.Now()
	go func() {
		cm.runPreCandidate()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("runPreCandidate did not return")
	}
	return time.Since(start)
}

// blockingPreVoteTransport задерживает ответ на RequestPreVote до закрытия
// канала release, чтобы истёк лимит времени сбора голосов.
type blockingPreVoteTransport struct {
	Transport
	release chan struct{}
}

func (m *blockingPreVoteTransport) RequestPreVote(_ ServerID, _ RequestPreVoteArgs) (RequestPreVoteReply, error) {
	<-m.release
	return RequestPreVoteReply{}, errors.New("blocked transport released")
}

func (m *blockingPreVoteTransport) RequestVote(_ ServerID, _ RequestVoteArgs) (RequestVoteReply, error) {
	return RequestVoteReply{}, nil
}

// refusingPreVoteTransport отклоняет каждый запрос RequestPreVote
// и указывает в ответе заданный терм.
type refusingPreVoteTransport struct {
	Transport
	term int
}

func (m *refusingPreVoteTransport) RequestPreVote(_ ServerID, _ RequestPreVoteArgs) (RequestPreVoteReply, error) {
	return RequestPreVoteReply{
		RPCHeader:   RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: 1},
		Term:        m.term,
		VoteGranted: false,
	}, nil
}

func (m *refusingPreVoteTransport) RequestVote(_ ServerID, _ RequestVoteArgs) (RequestVoteReply, error) {
	return RequestVoteReply{}, nil
}

// notImplementedPreVoteTransport возвращает contract.ErrNotImplemented
// при каждом вызове RequestPreVote.
type notImplementedPreVoteTransport struct {
	Transport
}

func (m *notImplementedPreVoteTransport) RequestPreVote(_ ServerID, _ RequestPreVoteArgs) (RequestPreVoteReply, error) {
	return RequestPreVoteReply{}, contract.ErrNotImplemented
}

func (m *notImplementedPreVoteTransport) RequestVote(_ ServerID, _ RequestVoteArgs) (RequestVoteReply, error) {
	return RequestVoteReply{}, nil
}

// TestPreVote_CollectTimeout_StepsDownToFollower проверяет, что без ответа
// соседа узел возвращается в состояние ведомого с прежним термом.
// Ожидание длится не менее DefaultReelectionTimeout.
func TestPreVote_CollectTimeout_StepsDownToFollower(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	release := make(chan struct{})
	cm := newPreVoteTestCM(&blockingPreVoteTransport{release: release}, 2)
	defer close(release)
	defer close(cm.shutdownCh)

	elapsed := runPreCandidateOnce(t, cm)

	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.cmState.state != Follower {
		t.Fatalf("state = %v after pre-vote timeout, want Follower", cm.cmState.state)
	}
	if cm.cmState.currentTerm != 2 {
		t.Fatalf("currentTerm = %d after pre-vote timeout, want 2 (pre-vote must not increment term)", cm.cmState.currentTerm)
	}
	if elapsed < time.Duration(DefaultReelectionTimeout) {
		t.Fatalf("step-down via pre-vote timeout took %v, want >= %v", elapsed, time.Duration(DefaultReelectionTimeout))
	}
}

// TestPreVote_QuorumLost_StepsDownToFollower проверяет, что после отказа
// единственного соседа узел возвращается в состояние ведомого с прежним
// термом до истечения DefaultReelectionTimeout.
func TestPreVote_QuorumLost_StepsDownToFollower(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	cm := newPreVoteTestCM(&refusingPreVoteTransport{term: 2}, 2)
	defer close(cm.shutdownCh)

	elapsed := runPreCandidateOnce(t, cm)

	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.cmState.state != Follower {
		t.Fatalf("state = %v after pre-vote loss, want Follower", cm.cmState.state)
	}
	if cm.cmState.currentTerm != 2 {
		t.Fatalf("currentTerm = %d after pre-vote loss, want 2 (pre-vote must not increment term)", cm.cmState.currentTerm)
	}
	if elapsed >= time.Duration(DefaultReelectionTimeout) {
		t.Fatalf("step-down via quorum loss took %v, want strictly faster than %v", elapsed, time.Duration(DefaultReelectionTimeout))
	}
}

// TestPreVote_ErrNotImplemented_Granted проверяет, что sendPreVoteToPeer
// засчитывает голос соседа при ошибке contract.ErrNotImplemented.
// Узел увеличивает терм на единицу и становится кандидатом или лидером.
func TestPreVote_ErrNotImplemented_Granted(t *testing.T) {
	defer leaktest.CheckTimeout(t, LeaktestBudget)()

	cm := newPreVoteTestCM(&notImplementedPreVoteTransport{}, 2)
	defer close(cm.shutdownCh)

	runPreCandidateOnce(t, cm)

	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.cmState.state != Candidate && cm.cmState.state != Leader {
		t.Fatalf("state = %v after ErrNotImplemented pre-vote, want Candidate or Leader", cm.cmState.state)
	}
	if cm.cmState.currentTerm != 3 {
		t.Fatalf("currentTerm = %d, want 3 (ErrNotImplemented counts as granted vote, election started)", cm.cmState.currentTerm)
	}
}
