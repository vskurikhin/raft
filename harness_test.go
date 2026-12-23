package raft

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"log"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

const _submitTimeout = 5 * time.Second

// Test-only константы бюджетов (единственный владелец).
// Разделение Protocol timeout / Test deadline / Poll interval.

const (
	// _testReelectionTimeout задаёт базовый интервал перевыборов в тестах
	// независимо от значения DefaultReelectionTimeout.
	_testReelectionTimeout = 430 * time.Millisecond

	// _maxElectionTimeout — верхняя граница времени до начала выборов в тестах.
	_maxElectionTimeout = 2 * _testReelectionTimeout

	// _preVoteRound — время, отведённое на один раунд предварительного голосования.
	_preVoteRound = _maxElectionTimeout

	// _inmemRPCTimeout — предельное время одного RPC через InmemTransport.
	_inmemRPCTimeout = transp.InmemTransportTimeout

	// _commitBudgetSteady — время ожидания фиксации при стабильном лидерстве.
	_commitBudgetSteady = 4 * (DefaultApplyBatchInterval + _inmemRPCTimeout)

	// _failoverBudgetMargin — запас времени на задержки при смене лидера.
	_failoverBudgetMargin = 200 * time.Millisecond

	// _commitBudgetAfterFailover учитывает время на перевыборы, предварительное
	// голосование и применение записей после смены лидера.
	_commitBudgetAfterFailover = 2*_maxElectionTimeout + _preVoteRound + DefaultApplyBatchInterval + _failoverBudgetMargin

	// _leaderElectionBudget — время на два интервала выборов и раунд
	// предварительного голосования.
	_leaderElectionBudget = 2*_maxElectionTimeout + _preVoteRound

	// _singleLeaderBudget даёт время на выборы и повторную отправку записей,
	// чтобы прежний лидер успел узнать о новом терме.
	_singleLeaderBudget = _leaderElectionBudget + _minReplicationBackoff

	// _snapshotConvergenceBudget — время ожидания снимка, включающего
	// последнюю запись журнала. Оно учитывает задержку применения записей
	// и ожидание очередного снимка.
	_snapshotConvergenceBudget = _commitBudgetSteady

	// _pollInterval — интервал между повторными проверками условия.
	_pollInterval = 10 * time.Millisecond
)

// testTimerConfig задаёт для стенда интервал перевыборов _testReelectionTimeout.
// Остальные временные параметры сохраняют значения по умолчанию.
func testTimerConfig() TimerConfig {
	return TimerConfig{
		ApplyBatch: DefaultApplyBatchInterval,
		Heartbeat:  DefaultHeartbeatTimeout,
		Reelection: _testReelectionTimeout,
		Ticker:     DefaultTickerTimeout,
	}
}

func init() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)
}

// Harness — тестовый стенд Raft. Узлы обмениваются сообщениями через
// InmemTransport без открытия сетевых портов.
//
// Мьютекс h.mu защищает commits, connected и alive. Перед остановкой
// узлов, работой с транспортом и вызовом Report его освобождают.
// Функции cond и diag в waitFor выполняются под h.mu, а методы
// CheckCommitted, CheckCommittedN и CheckNotCommitted захватывают его сами.
type Harness struct {
	mu sync.Mutex

	// cluster — список ConsensusModule, участвующих в кластере.
	cluster []*ConsensusModule

	// transports — in-memory транспорты для каждого узла.
	transports []*transp.InmemTransport

	storage []*store.MapStorage

	// commitChans содержит по одному каналу фиксации для каждого сервера.
	commitChans []chan CommitEntry

	// commits с индексом i содержит последовательность записей,
	// зафиксированных сервером i на текущий момент.
	commits [][]CommitEntry

	// connected содержит по одному логическому значению для каждого сервера
	// кластера и определяет, подключён ли данный сервер в настоящий момент
	// к соседям.
	connected []bool

	// alive содержит по одному логическому значению для каждого сервера
	// кластера и определяет, работает ли данный сервер в настоящий момент.
	alive []bool

	// shutdownOnce защищает Shutdown() от повторного вызова.
	shutdownOnce sync.Once

	// wg — регистрация коллекторов collectCommits; Shutdown() закрывает
	// каналы и присоединяет коллекторы через wg.Wait() (закрытие
	// каналов — только после гарантированного завершения producers).
	wg sync.WaitGroup

	// collectorDone содержит по одному каналу завершения коллектора
	// текущей incarnation каждого узла. Используется quiesce-барьером
	// CrashPeer: коллектор старой incarnation
	// присоединяется до очистки h.commits[id].
	collectorDone []chan struct{}

	n int
	t *testing.T
}

// HarnessOption настраивает узел после создания и до закрытия канала ready.
type HarnessOption func(cm *ConsensusModule)

// DisablePreVote отключает предварительное голосование на всех узлах стенда.
func DisablePreVote() HarnessOption {
	return func(cm *ConsensusModule) { cm.preVoteDisabled = true }
}

// NewHarness создаёт стенд из n узлов, соединённых через InmemTransport.
func NewHarness(t *testing.T, n int) *Harness {
	return NewHarnessWithOptions(t, n)
}

// NewHarnessWithOptions создаёт стенд и применяет настройки opts
// к каждому узлу до закрытия общего канала готовности.
func NewHarnessWithOptions(t *testing.T, n int, opts ...HarnessOption) *Harness {
	cluster := make([]*ConsensusModule, n)
	transports := make([]*transp.InmemTransport, n)
	connected := make([]bool, n)
	alive := make([]bool, n)
	commitChans := make([]chan CommitEntry, n)
	commits := make([][]CommitEntry, n)
	ready := make(chan any)
	storage := make([]*store.MapStorage, n)

	// Создаём транспорты и соединяем их все друг с другом.
	for i := 0; i < n; i++ {
		addr := ServerAddress("raft-" + itoa(i))
		transports[i] = transp.NewInmemTransport(addr)
	}

	// Соединяем все транспорты друг с другом.
	for i := 0; i < n; i++ {
		for j := 0; j < n; j++ {
			if i != j {
				transports[i].Connect(ServerID(j), transports[j])
			}
		}
	}

	// Создаём ConsensusModule для каждого узла.
	for i := 0; i < n; i++ {
		peerIds := make([]int, 0)
		for p := 0; p < n; p++ {
			if p != i {
				peerIds = append(peerIds, p)
			}
		}

		storage[i] = store.NewMapStorage()
		commitChans[i] = make(chan CommitEntry)
		cluster[i] = newAtomicTestCM(t,
			i, peerIds, transports[i],
			storage[i], NewCommitChannelFSM(commitChans[i]), ready,
		)
		// Тестовый временной профиль применяется после конструктора (до
		// пользовательских HarnessOption) и до close(ready); setter владеет
		// cm.mu в одной функции.
		// Узлы работают на тестовой базе независимо от умолчания.
		cluster[i].setTimerConfig(testTimerConfig())
		// Опции применяются после конструктора (фоновые горутины узла уже
		// запущены) и до close(ready); никаких изменений после запуска.
		for _, opt := range opts {
			opt(cluster[i])
		}
		alive[i] = true
		connected[i] = true
	}
	close(ready)

	h := &Harness{
		cluster:       cluster,
		transports:    transports,
		storage:       storage,
		commitChans:   commitChans,
		commits:       commits,
		connected:     connected,
		alive:         alive,
		collectorDone: make([]chan struct{}, n),
		n:             n,
		t:             t,
	}
	for i := 0; i < n; i++ {
		h.collectorDone[i] = h.startCollector(i, commitChans[i])
	}
	return h
}

// Shutdown останавливает работающие узлы. Для каждого узла метод ждёт
// завершения его горутин, затем закрывает транспорт и канал фиксации.
// После закрытия всех каналов метод ждёт завершения сборщиков записей.
// Ожидание проходит без удержания h.mu. Повторные вызовы безопасны.
func (h *Harness) Shutdown() {
	h.shutdownOnce.Do(func() {
		for i := 0; i < h.n; i++ {
			// [h.mu: чтение и сброс alive[i]] release — короткая секция;
			// Stop/Close/close выполняются вне h.mu.
			h.mu.Lock()
			wasAlive := h.alive[i]
			h.alive[i] = false
			h.mu.Unlock()

			if wasAlive {
				h.cluster[i].Stop()
				h.transports[i].Close()
			}
			close(h.commitChans[i])
		}
		// Join коллекторов — завершающий шаг последовательности
		// после возврата Shutdown ни одна горутина
		// не пишет в h.commits, поэтому чтение commits в assert'ах
		// после Shutdown детерминировано.
		h.wg.Wait()
	})
}

// DisconnectPeer разрывает соединения узла со всеми соседями.
// Состояние connected изменяется под h.mu, соединения закрываются вне блокировки.
func (h *Harness) DisconnectPeer(id int) {
	tlog("Disconnect %d", id)
	h.transports[id].DisconnectAll()
	for j := 0; j < h.n; j++ {
		if j != id {
			h.transports[j].Disconnect(ServerID(id))
		}
	}
	h.mu.Lock()
	h.connected[id] = false
	h.mu.Unlock()
}

// ReconnectPeer восстанавливает связь узла с работающими и подключёнными
// соседями. Узлы, отключённые отдельно, остаются изолированными.
func (h *Harness) ReconnectPeer(id int) {
	tlog("Reconnect %d", id)
	alive := h.aliveSnapshot()
	connected := h.connectedSnapshot()
	for j := 0; j < h.n; j++ {
		if j != id && alive[j] && connected[j] {
			h.transports[id].Connect(ServerID(j), h.transports[j])
			h.transports[j].Connect(ServerID(id), h.transports[id])
		}
	}
	h.mu.Lock()
	h.connected[id] = true
	h.mu.Unlock()
}

// aliveSnapshot возвращает копию alive. Метод сам захватывает h.mu.
func (h *Harness) aliveSnapshot() []bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]bool, h.n)
	copy(out, h.alive)
	return out
}

// connectedSnapshot возвращает копию connected. Метод сам захватывает h.mu.
func (h *Harness) connectedSnapshot() []bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]bool, h.n)
	copy(out, h.connected)
	return out
}

// CrashPeer имитирует сбой узла, сохраняя его хранилище.
// После остановки узла метод закрывает канал фиксации и ждёт завершения
// сборщика без удержания h.mu. Затем создаёт новый канал, запускает
// сборщик и очищает h.commits[id] до перезапуска узла.
func (h *Harness) CrashPeer(id int) {
	tlog("Crash %d", id)
	h.DisconnectPeer(id)

	// [h.mu: alive[id]=false] release — короткая секция.
	h.mu.Lock()
	h.alive[id] = false
	h.mu.Unlock()

	h.cluster[id].Stop()
	h.transports[id].Close()

	// Quiesce-барьер: join коллектора старой incarnation до очистки.
	oldCh := h.commitChans[id]
	close(oldCh)
	<-h.collectorDone[id]

	h.commitChans[id] = make(chan CommitEntry)
	h.collectorDone[id] = h.startCollector(id, h.commitChans[id])

	// [h.mu: очистка commits[id]] release — после join старого коллектора.
	h.mu.Lock()
	h.commits[id] = h.commits[id][:0]
	h.mu.Unlock()
}

// RestartPeer перезапускает узел с сохранёнными данными и новым транспортом.
// Узел подключается только к работающим соседям, которые не были изолированы.
func (h *Harness) RestartPeer(id int) {
	h.mu.Lock()
	alive := make([]bool, h.n)
	connected := make([]bool, h.n)
	copy(alive, h.alive)
	copy(connected, h.connected)
	h.mu.Unlock()

	if alive[id] {
		log.Fatalf("id=%d is alive in RestartPeer", id)
	}
	tlog("Restart %d", id)

	peerIds := make([]int, 0)
	for p := 0; p < h.n; p++ {
		if p != id {
			peerIds = append(peerIds, p)
		}
	}

	ready := make(chan any)
	addr := ServerAddress("raft-" + itoa(h.n) + "-" + itoa(id))
	h.transports[id] = transp.NewInmemTransport(addr)

	// Подключаем новый транспорт только к живым и связным соседям:
	// молчаливое восстановление разорванной связи запрещено инвариантом
	// связности харнесса.
	for j := 0; j < h.n; j++ {
		if j != id && alive[j] && connected[j] {
			h.transports[id].Connect(ServerID(j), h.transports[j])
			h.transports[j].Connect(ServerID(id), h.transports[id])
		}
	}

	h.cluster[id] = newAtomicTestCM(h.t,
		id, peerIds, h.transports[id],
		h.storage[id], NewCommitChannelFSM(h.commitChans[id]), ready,
	)
	// Тестовый временной профиль применяется так же, как при первичном
	// создании: до close(ready), setter владеет cm.mu в одной функции.
	h.cluster[id].setTimerConfig(testTimerConfig())
	close(ready)
	h.mu.Lock()
	h.alive[id] = true
	h.connected[id] = true
	h.mu.Unlock()
	h.waitForPeerReady(id)
}

// waitForPeerReady ждёт, пока Report вернёт идентификатор перезапущенного
// узла и восстановится связь со всеми работающими подключёнными соседями.
func (h *Harness) waitForPeerReady(id int) {
	h.t.Helper()
	deadline := time.Now().Add(_commitBudgetSteady)
	for time.Now().Before(deadline) {
		// Значения alive/connected снимаются под h.mu, Report()
		// вызывается вне её (инвариант границ).
		h.mu.Lock()
		alive := make([]bool, h.n)
		connected := make([]bool, h.n)
		copy(alive, h.alive)
		copy(connected, h.connected)
		h.mu.Unlock()
		reportID, _, _ := h.cluster[id].Report()
		ready := reportID == id
		if ready {
			for j := 0; j < h.n; j++ {
				if j != id && alive[j] && connected[j] && h.transports[id].IsDisconnected(ServerID(j)) {
					ready = false
					break
				}
			}
		}
		if ready {
			return
		}
		// poll-интервал condition-wait (не фиксированная пауза).
		time.Sleep(5 * time.Millisecond)
	}
	h.t.Fatalf("restarted peer %d did not become ready within %v", id, _commitBudgetSteady)
}

// PeerDropCallsAfterN сохранён для совместимости и не влияет на доставку RPC.
func (h *Harness) PeerDropCallsAfterN(id int, n int) {
	tlog("peer %d drop calls after %d (no-op)", id, n)
}

// PeerDontDropCalls сохранён для совместимости и не влияет на доставку RPC.
func (h *Harness) PeerDontDropCalls(id int) {
	tlog("peer %d don't drop calls (no-op)", id)
}

// CheckSingleLeader ждёт, пока среди подключённых узлов останется один
// лидер, и возвращает его идентификатор и терм. Два лидера в одном терме
// означают ошибку теста. Если термы различаются, опрос продолжается
// в пределах _singleLeaderBudget. Прежний лидер может стать ведомым,
// узнав о большем терме или потеряв связь с кворумом.
func (h *Harness) CheckSingleLeader() (int, int) {
	h.t.Helper()
	return h.waitSingleLeader(_singleLeaderBudget)
}

// waitSingleLeader возвращает идентификатор и терм единственного лидера.
// При ошибке опроса завершает тест и выводит состояние узлов.
func (h *Harness) waitSingleLeader(budget time.Duration) (int, int) {
	h.t.Helper()
	id, term, err := h.pollSingleLeader(budget)
	if err != nil {
		h.t.Fatalf("%v\n  %s", err, h.nodeStates())
	}
	return id, term
}

// pollSingleLeader возвращает идентификатор и терм единственного лидера.
// Если обнаружены два лидера в одном терме или время ожидания истекло,
// возвращает ошибку.
func (h *Harness) pollSingleLeader(budget time.Duration) (int, int, error) {
	deadline := time.Now().Add(budget)
	for {
		connected := h.connectedSnapshot()
		leaderId := -1
		leaderTerm := -1
		multiple := false
		for i := 0; i < h.n; i++ {
			if !connected[i] {
				continue
			}
			_, term, isLeader := h.cluster[i].Report()
			if !isLeader {
				continue
			}
			if leaderId < 0 {
				leaderId, leaderTerm = i, term
				continue
			}
			if term == leaderTerm {
				return -1, -1, fmt.Errorf(
					"servers %d and %d both think they're leaders in term %d (election safety violation)",
					leaderId, i, term,
				)
			}
			// Лидеры в разных термах: изолированный лидер прежнего терма
			// уходит в step-down с задержкой повторов репликации.
			multiple = true
		}
		if leaderId >= 0 && !multiple {
			return leaderId, leaderTerm, nil
		}
		if !time.Now().Before(deadline) {
			break
		}
		time.Sleep(_pollInterval)
	}

	return -1, -1, fmt.Errorf(
		"no single leader within budget %v (polled %v):\n"+
			"  expected: exactly one leader among connected peers (election safety)",
		budget, _pollInterval,
	)
}

// nodeStates сообщает для каждого узла, работает ли он, подключён ли
// к кластеру, каков его терм и считает ли он себя лидером.
// Метод освобождает h.mu перед вызовами Report.
func (h *Harness) nodeStates() string {
	connected := h.connectedSnapshot()
	alive := h.aliveSnapshot()

	var sb strings.Builder
	sb.WriteString("state:")
	for i := 0; i < h.n; i++ {
		if h.cluster[i] == nil {
			_, _ = fmt.Fprintf(&sb, " [%d: <no CM>]", i)
			continue
		}
		_, term, isLeader := h.cluster[i].Report()
		role := "follower/other"
		if isLeader {
			role = "leader"
		}
		_, _ = fmt.Fprintf(
			&sb, " [%d: %s term=%d connected=%t alive=%t]",
			i, role, term, connected[i], alive[i],
		)
	}
	return sb.String()
}

// WaitForSingleLeader выполняет проверку CheckSingleLeader с заданным
// временем ожидания и возвращает идентификатор лидера и его терм.
func (h *Harness) WaitForSingleLeader(timeout time.Duration) (int, int) {
	h.t.Helper()
	return h.waitSingleLeader(timeout)
}

// GetTerm возвращает текущий терм узла или −1, если идентификатор
// в ответе Report не совпадает с serverID.
func (h *Harness) GetTerm(serverID int) int {
	id, term, _ := h.cluster[serverID].Report()
	if id != serverID {
		return -1
	}
	return term
}

// CheckNoLeader проверяет, что ни один из подключённых серверов
// не считает себя лидером. Значения connected снимаются под h.mu,
// Report() опрашивается вне блокировки.
func (h *Harness) CheckNoLeader() {
	h.t.Helper()
	connected := h.connectedSnapshot()
	for i := 0; i < h.n; i++ {
		if connected[i] {
			_, _, isLeader := h.cluster[i].Report()
			if isLeader {
				h.t.Fatalf("server %d leader; want none", i)
			}
		}
	}
}

// waitFor периодически проверяет условие cond. Если время ожидания
// истекло, возвращает ошибку с описанием условия и состоянием узлов.
// Дополнительные сведения собирает diag, если эта функция задана.
//
// Вызывающий код должен освободить h.mu до вызова waitFor.
// Функции cond и diag выполняются под h.mu и не должны захватывать
// этот мьютекс повторно.
func (h *Harness) waitFor(desc string, budget time.Duration, cond func() bool, diag func() string) error {
	var diagCond func() string
	if diag != nil {
		// Диагностика исполняется под h.mu — та же конвенция, что у cond.
		diagCond = func() string {
			h.mu.Lock()
			defer h.mu.Unlock()
			return diag()
		}
	}
	err := waitCond(desc, budget, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return cond()
	}, diagCond)
	if err == nil {
		return nil
	}
	// Хвост nodeStates() — часть контракта диагностики waitFor;
	// вызывается без удерживаемой h.mu.
	return fmt.Errorf("%s\n  %s", err, h.nodeStates())
}

// waitCond проверяет cond сразу и затем с интервалом _pollInterval.
// Возвращает nil при выполнении условия. Если время истекло, возвращает
// ошибку с описанием условия и результатом diag, если функция задана.
// Функции cond и diag сами обеспечивают необходимую синхронизацию.
func waitCond(desc string, budget time.Duration, cond func() bool, diag func() string) error {
	deadline := time.Now().Add(budget)
	for {
		if cond() {
			return nil
		}
		if !time.Now().Before(deadline) {
			break
		}
		time.Sleep(_pollInterval)
	}

	details := ""
	if diag != nil {
		details = diag()
	}
	return fmt.Errorf(
		"wait timeout (budget %v, polled %v):\n  expected: %s\n  %s",
		budget, _pollInterval, desc, details,
	)
}

// intCommandBytes кодирует номер команды для CommitEntry.Data
// восемью байтами, начиная со старшего.
func intCommandBytes(cmd int) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(cmd))
	return b
}

// intCommandValue восстанавливает номер команды из восьми байтов.
// При другой длине данных завершает тест с ошибкой.
func intCommandValue(t testing.TB, data []byte) int {
	t.Helper()
	if len(data) != 8 {
		t.Fatalf("commits data %x is not an int command", data)
	}
	return int(binary.BigEndian.Uint64(data))
}

// committedOn возвращает число подключённых узлов, зафиксировавших cmd.
// Признак converged истинен, если списки фиксации всех подключённых узлов
// имеют равную длину и содержат cmd на одной позиции с одинаковым
// индексом журнала.
//
// Требует удержания h.mu.
func (h *Harness) committedOn(cmd int) (nc int, converged bool) {
	commitsLen := -1
	lenEqual := true
	for i := 0; i < h.n; i++ {
		if !h.connected[i] {
			continue
		}
		if commitsLen < 0 {
			commitsLen = len(h.commits[i])
		} else if len(h.commits[i]) != commitsLen {
			lenEqual = false
		}
		for c := range h.commits[i] {
			if bytes.Equal(h.commits[i][c].Data, intCommandBytes(cmd)) {
				nc++
				break
			}
		}
	}
	if commitsLen < 0 || !lenEqual {
		// Подключённых узлов нет либо журналы фиксаций разошлись —
		// предусловие CheckCommitted не выполнено.
		return nc, false
	}

	for c := 0; c < commitsLen; c++ {
		index := -1
		same := true
		for i := 0; i < h.n; i++ {
			if !h.connected[i] {
				continue
			}
			if !bytes.Equal(h.commits[i][c].Data, intCommandBytes(cmd)) {
				same = false
				break
			}
			if index < 0 {
				index = h.commits[i][c].Index
			} else if h.commits[i][c].Index != index {
				same = false
				break
			}
		}
		if same {
			return nc, true
		}
	}
	return nc, false
}

// commitValuesOn возвращает число подключённых узлов, зафиксировавших
// cmd, и признак равенства длин списков фиксации. Позиции команды
// и индексы журнала могут различаться.
//
// Требует удержания h.mu.
func (h *Harness) commitValuesOn(cmd int) (nc int, lengthsConverged bool) {
	commitsLen := -1
	lengthsEqual := true
	for i := 0; i < h.n; i++ {
		if !h.connected[i] {
			continue
		}
		if commitsLen < 0 {
			commitsLen = len(h.commits[i])
		} else if len(h.commits[i]) != commitsLen {
			lengthsEqual = false
		}
		for c := range h.commits[i] {
			if bytes.Equal(h.commits[i][c].Data, intCommandBytes(cmd)) {
				nc++
				break
			}
		}
	}
	if commitsLen < 0 {
		return nc, false
	}
	return nc, lengthsEqual
}

// checkCommittedValues проверяет без ожидания, что есть подключённые узлы
// и каждый из них зафиксировал cmd. Позиция и индекс записи не учитываются.
func (h *Harness) checkCommittedValues(cmd int) {
	h.t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	nc := 0
	for i := 0; i < h.n; i++ {
		if !h.connected[i] {
			continue
		}
		nc++
		found := false
		for c := range h.commits[i] {
			if bytes.Equal(h.commits[i][c].Data, intCommandBytes(cmd)) {
				found = true
				break
			}
		}
		if !found {
			h.t.Fatalf("cmd=%d not committed on connected peer %d: commits[%d] = %v", cmd, i, i, h.commits[i])
		}
	}
	if nc == 0 {
		h.t.Fatalf("cmd=%d: no connected peers", cmd)
	}
}

// commitsDiag возвращает строку состояния h.commits для диагностики.
// Требует удержания h.mu.
func (h *Harness) commitsDiag() string {
	var sb strings.Builder
	sb.WriteString("commits:")
	for i := 0; i < h.n; i++ {
		_, _ = fmt.Fprintf(&sb, " len[%d]=%d", i, len(h.commits[i]))
		if n := len(h.commits[i]); n > 0 {
			_, _ = fmt.Fprintf(&sb, " last[%d]=%v", i, h.commits[i][n-1].Data)
		}
	}
	return sb.String()
}

// CheckCommitted проверяет, что все подключённые узлы зафиксировали cmd
// на одной позиции с одинаковым индексом журнала. Возвращает число
// этих узлов и индекс записи.
//
// Метод не ждёт поступления записей. После возврата SubmitToServer
// сборщик ещё может не успеть обновить h.commits. Для ожидания
// и последующей проверки используйте WaitForCommit.
func (h *Harness) CheckCommitted(cmd int) (nc int, index int) {
	h.t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()

	commitsLen := -1
	for i := 0; i < h.n; i++ {
		if h.connected[i] {
			if commitsLen >= 0 {
				if len(h.commits[i]) != commitsLen {
					h.t.Fatalf("commits[%d] = %d, commitsLen = %d", i, h.commits[i], commitsLen)
				}
			} else {
				commitsLen = len(h.commits[i])
			}
		}
	}

	for c := 0; c < commitsLen; c++ {
		cmdAtC := -1
		for i := 0; i < h.n; i++ {
			if h.connected[i] {
				cmdOfN := intCommandValue(h.t, h.commits[i][c].Data)
				if cmdAtC >= 0 {
					if cmdOfN != cmdAtC {
						h.t.Errorf("got %d, want %d at h.commits[%d][%d]", cmdOfN, cmdAtC, i, c)
					}
				} else {
					cmdAtC = cmdOfN
				}
			}
		}
		if cmdAtC == cmd {
			index := -1
			nc := 0
			for i := 0; i < h.n; i++ {
				if h.connected[i] {
					if index >= 0 && h.commits[i][c].Index != index {
						h.t.Errorf("got Index=%d, want %d at h.commits[%d][%d]", h.commits[i][c].Index, index, i, c)
					} else {
						index = h.commits[i][c].Index
					}
					nc++
				}
			}
			return nc, index
		}
	}

	h.t.Errorf("cmd=%d not found in commits", cmd)
	return -1, -1
}

// CheckCommittedN выполняет проверку CheckCommitted без ожидания
// и сверяет число узлов, зафиксировавших cmd, с n.
func (h *Harness) CheckCommittedN(cmd int, n int) {
	h.t.Helper()
	nc, _ := h.CheckCommitted(cmd)
	if nc != n {
		h.t.Errorf("CheckCommittedN got nc=%d, want %d", nc, n)
	}
}

// WaitForCommit ждёт согласованной фиксации cmd на подключённых узлах
// и проверяет, что их ровно n. Время ожидания учитывает возможные перевыборы.
func (h *Harness) WaitForCommit(cmd int, n int) {
	h.t.Helper()
	h.WaitForCommitBudget(cmd, n, _commitBudgetAfterFailover)
}

// WaitForCommitBudget ждёт согласованной фиксации cmd как минимум
// на n подключённых узлах в течение заданного времени. Затем вызывает
// CheckCommittedN для проверки точного числа узлов, даже если время истекло.
func (h *Harness) WaitForCommitBudget(cmd int, n int, budget time.Duration) {
	h.t.Helper()
	desc := fmt.Sprintf("cmd=%d committed on >=%d connected peers (converged)", cmd, n)
	err := h.waitFor(
		desc, budget,
		func() bool {
			nc, converged := h.committedOn(cmd)
			return nc >= n && converged
		},
		h.commitsDiag,
	)
	if err != nil {
		h.t.Errorf("WaitForCommit %v", err)
	}
	// Assert выполняется ВНЕ h.mu (CheckCommittedN берёт её сам).
	h.CheckCommittedN(cmd, n)
}

// WaitForCommitAll ждёт согласованной фиксации cmd на всех подключённых
// узлах, затем вызывает CheckCommitted.
func (h *Harness) WaitForCommitAll(cmd int, timeout time.Duration) {
	h.t.Helper()
	desc := fmt.Sprintf("cmd=%d committed on all connected peers (converged)", cmd)
	err := h.waitFor(
		desc, timeout,
		func() bool {
			nc, converged := h.committedOn(cmd)
			connected := 0
			for i := 0; i < h.n; i++ {
				if h.connected[i] {
					connected++
				}
			}
			return converged && nc == connected
		},
		h.commitsDiag,
	)
	if err != nil {
		h.t.Errorf("WaitForCommitAll %v", err)
	}
	h.CheckCommitted(cmd)
}

// WaitForCommitConvergedValues ждёт, пока списки фиксации сравняются
// по длине и cmd появится хотя бы на n подключённых узлах. Затем проверяет
// наличие cmd на каждом подключённом узле независимо от позиции и индекса.
func (h *Harness) WaitForCommitConvergedValues(cmd int, n int) {
	h.t.Helper()
	h.WaitForCommitConvergedValuesBudget(cmd, n, _commitBudgetAfterFailover)
}

// WaitForCommitConvergedValuesBudget выполняет ту же проверку, что и
// WaitForCommitConvergedValues, с заданным временем ожидания.
// Итоговая проверка выполняется и по истечении этого времени.
func (h *Harness) WaitForCommitConvergedValuesBudget(cmd int, n int, budget time.Duration) {
	h.t.Helper()
	desc := fmt.Sprintf("cmd=%d present on >=%d connected peers (converged lengths)", cmd, n)
	err := h.waitFor(
		desc, budget,
		func() bool {
			nc, lengthsConverged := h.commitValuesOn(cmd)
			return nc >= n && lengthsConverged
		},
		h.commitsDiag,
	)
	if err != nil {
		h.t.Errorf("WaitForCommitConvergedValues %v", err)
	}
	h.checkCommittedValues(cmd)
}

// waitForSuffrage ждёт, пока в конфигурации узла observerID право голоса
// узла target будет соответствовать suffrage. Возвращаемая GetConfiguration
// конфигурация может быть ещё не зафиксирована.
func (h *Harness) waitForSuffrage(observerID int, target ServerID, suffrage ServerSuffrage, budget time.Duration) {
	h.t.Helper()
	deadline := time.Now().Add(budget)
	for {
		cfg := h.cluster[observerID].GetConfiguration().Configuration()
		for _, srv := range cfg.ConfigServers {
			if srv.ID == target && srv.Suffrage == suffrage {
				return
			}
		}
		if !time.Now().Before(deadline) {
			break
		}
		time.Sleep(_pollInterval)
	}
	h.t.Fatalf(
		"waitForSuffrage timeout (budget %v, polled %v):\n"+
			"  expected: server %d sees server %d with suffrage %v\n  %s",
		budget, _pollInterval, observerID, target, suffrage, h.nodeStates(),
	)
}

// waitForIsolated ждёт разрыва связи в обоих направлениях между
// узлом id и каждым другим работающим узлом.
func (h *Harness) waitForIsolated(id int, budget time.Duration) {
	h.t.Helper()
	deadline := time.Now().Add(budget)
	for {
		alive := h.aliveSnapshot()
		isolated := true
		for j := 0; j < h.n; j++ {
			if j == id || !alive[j] {
				continue
			}
			if !h.transports[id].IsDisconnected(ServerID(j)) ||
				!h.transports[j].IsDisconnected(ServerID(id)) {
				isolated = false
				break
			}
		}
		if isolated {
			return
		}
		if !time.Now().Before(deadline) {
			break
		}
		time.Sleep(_pollInterval)
	}
	h.t.Fatalf(
		"waitForIsolated timeout (budget %v, polled %v):\n"+
			"  expected: server %d is disconnected from every live peer\n  %s",
		budget, _pollInterval, id, h.nodeStates(),
	)
}

// applyInflightCount возвращает число записей в leaderState.inflight
// узла id. У нового лидера в это число может входить запись LogNoop.
func (h *Harness) applyInflightCount(id int) int {
	cm := h.cluster[id]
	cm.mu.Lock()
	defer cm.mu.Unlock()
	return len(cm.leaderState.inflight)
}

// waitForApplyInflight ждёт, пока в leaderState.inflight узла id
// будет хотя бы want записей. При выборе порога учитывают число
// записей, уже находившихся там до вызова Apply.
func (h *Harness) waitForApplyInflight(id int, want int, budget time.Duration) {
	h.t.Helper()
	deadline := time.Now().Add(budget)
	for {
		if h.applyInflightCount(id) >= want {
			return
		}
		if !time.Now().Before(deadline) {
			break
		}
		time.Sleep(_pollInterval)
	}
	h.t.Fatalf(
		"waitForApplyInflight timeout (budget %v, polled %v):\n"+
			"  expected: server %d has >=%d inflight Apply futures (got %d)\n  %s",
		budget, _pollInterval, id, want, h.applyInflightCount(id), h.nodeStates(),
	)
}

// lastLogIndex возвращает индекс последней записи журнала узла id.
// Читается под cm.mu; h.mu не участвует.
func (h *Harness) lastLogIndex(id int) int {
	cm := h.cluster[id]
	cm.mu.Lock()
	defer cm.mu.Unlock()
	return cm.cmState.lastLogIndex
}

// readTimerConfig возвращает временные параметры узла id под cm.mu.
func (h *Harness) readTimerConfig(id int) (reelection, heartbeat, ticker, applyBatch time.Duration) {
	cm := h.cluster[id]
	cm.mu.Lock()
	defer cm.mu.Unlock()
	return cm.reelectionTimeout, cm.heartbeatTimeout, cm.tickerTimeout, cm.applyBatchInterval
}

// waitForLastLogIndex ждёт, пока индекс последней записи журнала узла id
// достигнет want или превысит его. Применения записи ждать не требуется.
func (h *Harness) waitForLastLogIndex(id, want int, budget time.Duration) {
	h.t.Helper()
	if err := waitCond(
		"log of the node reaches the expected index",
		budget,
		func() bool { return h.lastLogIndex(id) >= want },
		func() string { return "lastLogIndex = " + itoa(h.lastLogIndex(id)) },
	); err != nil {
		h.t.Fatalf("waitForLastLogIndex(server %d, want %d): %v\n  %s", id, want, err, h.nodeStates())
	}
}

// CheckNotCommitted проверяет без ожидания, что ни один подключённый
// узел не зафиксировал cmd. Перед проверкой следует дождаться завершения
// предыдущих операций, например фиксации следующей команды.
func (h *Harness) CheckNotCommitted(cmd int) {
	h.t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()

	for i := 0; i < h.n; i++ {
		if h.connected[i] {
			for c := 0; c < len(h.commits[i]); c++ {
				gotCmd := intCommandValue(h.t, h.commits[i][c].Data)
				if gotCmd == cmd {
					h.t.Errorf("found %d at commits[%d][%d], expected none", cmd, i, c)
				}
			}
		}
	}
}

// SubmitToServer отправляет команду узлу и ждёт результата Apply.
// Возвращает индекс записи, а при ошибке или истечении времени ожидания — −1.
func (h *Harness) SubmitToServer(serverId int, cmd int) int {
	future := h.cluster[serverId].Apply(intCommandBytes(cmd), 0)

	errCh := make(chan error, 1)
	go func() {
		errCh <- future.Error()
	}()

	select {
	case err := <-errCh:
		if err != nil {
			return -1
		}
		return future.Index()
	case <-time.After(_submitTimeout):
		return -1
	}
}

func tlog(format string, a ...any) {
	format = "[TEST] " + format
	log.Printf(format, a...)
}

func sleepMs(n int) {
	time.Sleep(time.Duration(n) * time.Millisecond)
}

// startCollector запускает сборщик записей узла i и возвращает канал,
// который закрывается при завершении сборщика.
func (h *Harness) startCollector(i int, ch chan CommitEntry) chan struct{} {
	done := make(chan struct{})
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		defer close(done)
		h.collectCommits(i, ch)
	}()
	return done
}

// collectCommits добавляет записи из канала ch в h.commits[i] под h.mu.
// У каждого узла один сборщик, поэтому записи видны в порядке поступления.
// После закрытия канала сборщик завершает работу.
func (h *Harness) collectCommits(i int, ch <-chan CommitEntry) {
	for c := range ch {
		h.mu.Lock()
		tlog("collectCommits(%d) got %+v", i, c)
		h.commits[i] = append(h.commits[i], c)
		h.mu.Unlock()
	}
}

// LeadershipTransfer инициирует передачу лидерства через публичный API.
func (h *Harness) LeadershipTransfer(serverID int, targetID ServerID) LeadershipTransferFuture {
	return h.cluster[serverID].LeadershipTransfer(targetID)
}

// SendTimeoutNow отправляет запрос TimeoutNow напрямую через транспорт
// от узла from к узлу to.
func (h *Harness) SendTimeoutNow(from, to int) (TimeoutNowResponse, error) {
	return h.transports[from].TimeoutNow(
		ServerID(to),
		TimeoutNowRequest{
			RPCHeader: RPCHeader{
				ProtocolVersion: ProtocolVersion,
				ServerID:        from,
			},
		},
	)
}

// CheckLeaderIs проверяет, что лидером является указанный сервер.
func (h *Harness) CheckLeaderIs(expectedID int) {
	h.t.Helper()
	leaderID, _ := h.CheckSingleLeader()
	if leaderID != expectedID {
		h.t.Fatalf("leader = %d, want %d", leaderID, expectedID)
	}
}

// itoa возвращает десятичную запись неотрицательного числа.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	pos := len(buf)
	for n > 0 {
		pos--
		buf[pos] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[pos:])
}
