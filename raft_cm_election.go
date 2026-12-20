package raft

import (
	"context"
	"log/slog"
	"math/rand"
	"sync/atomic"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// _preVoteJitterMs задаёт диапазон случайной паузы после успешного
// предварительного голосования. Пауза длится от 0 до _preVoteJitterMs−1 мс
// и снижает вероятность одновременного начала выборов несколькими узлами.
const _preVoteJitterMs = 50

// forcedReelectionEnv — имя переменной окружения, включающей режим
// принудительных перевыборов при непустом значении.
const forcedReelectionEnv = "RAFT_FORCE_MORE_REELECTION"

// _forcedReelectionHook хранит признак принудительных перевыборов.
// При создании каждого модуля значение обновляется по переменной
// окружения. В этом режиме узлы чаще выбирают одинаковое время ожидания.
var _forcedReelectionHook atomic.Bool

// becomeFollowerLocked переводит узел в состояние ведомого, сбрасывает
// сведения о лидере и перезапускает таймер выборов. При увеличении терма
// узел сбрасывает отданный голос и сохраняет состояние.
// Если узел был лидером, метод подаёт сигнал завершения цикла лидера.
// Требует удержания cm.mu.
func (cm *ConsensusModule) becomeFollowerLocked(term int) {
	wasLeader := cm.cmState.state == Leader
	if traceEnabled(_traceLevelKeyEvents) {
		cm.traceLogfLocked("becomes Follower with term=%d; len(log)=%v", term, len(cm.cmState.log))
	}

	// Сбрасываем inflightAE для всех соседей при потере лидерства.
	// Это гарантирует, что новый лидер начнёт с «чистого листа».
	// Проверка на nil защищает от обращения к несуществующему пиру:
	// запись в nil *atomic.Bool приведёт к панике.
	for peerID := range cm.leaderState.inflightAE {
		if cm.leaderState.inflightAE[peerID] != nil {
			cm.leaderState.inflightAE[peerID].Store(false)
		}
	}

	cm.cmState.state = Follower
	if wasLeader {
		if term > cm.cmState.currentTerm {
			cm.counters.stepDowns.higherTerm.Add(1)
		}
		// Очищаем состояние повторных попыток репликации, связанное с ролью лидера.
		// Жизненный цикл этих полей строго привязан к роли Leader;
		// такой сброс исключает утечки и некорректное использование при смене роли.
		cm.leaderState.replFailures = nil
		cm.leaderState.lastAttempt = nil
		select {
		case cm.stepDown <- struct{}{}:
		default:
		}
	}
	if term > cm.cmState.currentTerm {
		cm.cmState.currentTerm = term
		cm.cmState.votedFor = -1
		cm.persistToStorageLocked(persistSourceFollowerTerm)
	}
	cm.cmState.leaderLastContact = time.Time{}
	cm.cmState.leaderID = -1
	cm.cmState.electionResetEvent = time.Now()

	select {
	case <-cm.cmState.electionTimerDone:
	default:
		close(cm.cmState.electionTimerDone)
	}
	cm.cmState.electionTimerDone = make(chan struct{})
	cm.goSpawnLocked(cm.runElectionTimer)
}

// startElectionLocked переводит узел в состояние кандидата, увеличивает
// терм, учитывает голос за себя и сохраняет состояние. Единственный
// голосующий узел сразу становится лидером. В остальных случаях кандидат
// отправляет RequestVote голосующим соседям и запускает таймер выборов.
//
// При передаче лидерства признак LeadershipTransfer позволяет соседям
// рассмотреть запрос, даже если им известен лидер. Кандидат запоминает
// значение candidateFromLeadershipTransfer для текущих выборов
// и сбрасывает признак до рассылки.
// Требует удержания cm.mu.
func (cm *ConsensusModule) startElectionLocked() {
	startTimeNow := time.Now()
	defer func() { cm.latency.election.observe(time.Since(startTimeNow)) }()
	cm.cmState.state = Candidate
	cm.cmState.currentTerm += 1
	savedCurrentTerm := cm.cmState.currentTerm
	cm.cmState.electionResetEvent = time.Now()
	cm.cmState.votedFor = cm.id
	cm.persistToStorageLocked(persistSourceCandidate)
	if traceEnabled(_traceLevelKeyEvents) {
		cm.traceLogfLocked(
			"becomes Candidate (currentTerm=%d); len(log)=%v",
			savedCurrentTerm, len(cm.cmState.log),
		)
	}

	// Сохраняем флаг в локальную переменную до его сброса.
	isLeadershipTransfer := cm.cmState.candidateFromLeadershipTransfer.Load()
	// Сбрасываем флаг, чтобы последующие обычные выборы не имели этого флага.
	cm.cmState.candidateFromLeadershipTransfer.Store(false)

	// Определяем состав кластера из текущей конфигурации.
	cfg := cm.cmState.configurations.latest
	voters := voterIDs(cfg)
	voterCount := len(voters)

	// Одиночный узел: побеждает на выборах немедленно.
	if voterCount <= 1 {
		cm.startLeaderLocked()
		return
	}

	var votesReceived atomic.Int32
	votesReceived.Store(1)

	// Параллельно отправить RPC-запросы RequestVote всем голосующим.
	for _, s := range cfg.ConfigServers {
		peerID := int(s.ID)
		if peerID == cm.id {
			continue
		}
		if s.Suffrage != Voter {
			continue
		}
		cm.goSpawnLocked(func() {
			cm.requestVoteFromPeer(peerID, savedCurrentTerm, voterCount, isLeadershipTransfer, &votesReceived)
		})
	}

	// Запустить новый таймер выборов на случай, если текущие выборы не завершатся успешно.
	cm.goSpawnLocked(cm.runElectionTimer)
}

// requestVoteFromPeer отправляет RequestVote одному соседу без удержания
// cm.mu. Кандидат засчитывает голос, если сосед его предоставил и терм
// ответа совпадает с текущим. При большем терме кандидат становится
// ведомым. Счётчик votesReceived общий для всех запросов этих выборов.
func (cm *ConsensusModule) requestVoteFromPeer(
	peerID, savedCurrentTerm, voterCount int,
	isLeadershipTransfer bool,
	votesReceived *atomic.Int32,
) {
	cm.mu.Lock()
	savedLastLogIndex, savedLastLogTerm := cm.lastLogIndexAndTermLocked()
	cm.mu.Unlock()

	args := RequestVoteArgs{
		RPCHeader: RPCHeader{
			ProtocolVersion: ProtocolVersion,
			ServerID:        cm.id,
		},
		Term:               savedCurrentTerm,
		CandidateID:        cm.id,
		LastLogIndex:       savedLastLogIndex,
		LastLogTerm:        savedLastLogTerm,
		LeadershipTransfer: isLeadershipTransfer,
	}

	if traceEnabled(_traceLevelKeyEvents) {
		cm.traceLogf("sending RequestVote to %d: %+v", peerID, args)
	}
	reply, err := cm.transport.RequestVote(ServerID(peerID), args)
	//nolint:nestif // проверки уровня механически повышают метрики, логика не меняется
	if err == nil {
		cm.mu.Lock()
		if traceEnabled(_traceLevelKeyEvents) {
			cm.traceLogfLocked("received RequestVoteReply %+v", reply)
		}

		if cm.cmState.state != Candidate {
			if traceEnabled(_traceLevelKeyEvents) {
				cm.traceLogfLocked("while waiting for reply, state = %v", cm.cmState.state)
			}
			cm.mu.Unlock()
			return
		}

		if reply.Term > cm.cmState.currentTerm {
			if traceEnabled(_traceLevelKeyEvents) {
				cm.traceLogfLocked("term out of date in RequestVoteReply")
			}
			cm.becomeFollowerLocked(reply.Term)
			cm.mu.Unlock()
			return
		} else if reply.Term == cm.cmState.currentTerm {
			if reply.VoteGranted {
				votesReceived.Add(1)
				if int(votesReceived.Load()) >= quorumSize(voterCount) {
					// Выиграл выборы!
					if traceEnabled(_traceLevelProgress) {
						cm.traceLogfLocked("wins election with %d votes", votesReceived.Load())
					}
					cm.startLeaderLocked()
					cm.mu.Unlock()
					slog.Info("wins election", slog.Int("votes", int(votesReceived.Load())))
					return
				}
			}
		}
		cm.mu.Unlock()
	}
}

// runElectionTimer отслеживает время ожидания выборов у голосующего
// ведомого или кандидата. По истечении лимита запускает предварительное
// голосование. Если оно отключено или передаётся лидерство, сразу начинает
// выборы. Таймер завершается при смене терма, выходе из этих ролей
// или получении сигнала остановки.
func (cm *ConsensusModule) runElectionTimer() {
	timeoutDuration := cm.electionTimeout()
	cm.mu.Lock()
	termStarted := cm.cmState.currentTerm
	electionTimerDone := cm.cmState.electionTimerDone
	// Такт тикера читается под cm.mu и нормализуется: нулевое или
	// отрицательное значение (литеральный тестовый CM) заменяется умолчанием.
	tickerTimeout := cm.tickerTimeout
	if tickerTimeout <= 0 {
		tickerTimeout = DefaultTickerTimeout
	}

	// Nonvoter не участвует в выборах — не запускаем таймер.
	if !hasVote(cm.cmState.configurations.latest, cm.id) {
		cm.mu.Unlock()
		return
	}

	cm.mu.Unlock()
	if traceEnabled(_traceLevelLoops) {
		cm.traceLogf("election timer started (%v), term=%d", timeoutDuration, termStarted)
	}

	// Цикл таймера работает, пока не наступит одно из условий:
	//   - Истекло время ожидания без получения сообщений от лидера — тогда
	//     узел инициирует выборы (или Pre‑Vote, если включён).
	//   - Изменился текущий терм — значит, контекст выборов устарел.
	//   - Узел вышел из состояний Follower/Candidate (например, стал лидером).
	//   - Получен сигнал остановки таймера (electionTimerDone) или общий сигнал
	//     завершения работы модуля (shutdownCh).
	ticker := time.NewTicker(tickerTimeout)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			cm.mu.Lock()
			if cm.cmState.state != Candidate && cm.cmState.state != Follower {
				if traceEnabled(_traceLevelLoops) {
					cm.traceLogfLocked("in election timer state=%s, bailing out", cm.cmState.state)
				}
				cm.mu.Unlock()
				return
			}

			if termStarted != cm.cmState.currentTerm {
				if traceEnabled(_traceLevelLoops) {
					cm.traceLogfLocked(
						"in election timer term changed from %d to %d, bailing out",
						termStarted, cm.cmState.currentTerm,
					)
				}
				cm.mu.Unlock()
				return
			}

			// Начать выборы (или Pre-Vote), если в течение времени ожидания мы
			// не получили сообщение от лидера или не проголосовали за кого-либо.
			if elapsed := time.Since(cm.cmState.electionResetEvent); elapsed >= timeoutDuration {
				if cm.preVoteDisabled || cm.cmState.candidateFromLeadershipTransfer.Load() {
					cm.startElectionLocked()
					cm.mu.Unlock()
					return
				}
				cm.mu.Unlock()
				cm.goSpawn(cm.runPreCandidate)
				return
			}
			cm.mu.Unlock()

		case <-electionTimerDone:
			return
		case <-cm.shutdownCh:
			return
		}
	}
}

// runPreCandidate проводит предварительное голосование без увеличения
// терма. Ведомый или кандидат может начать новый раунд. Единственный
// голосующий узел сразу переходит к выборам.
//
// При получении кворума узел после случайной паузы начинает выборы,
// если остаётся в состоянии PreCandidate. Если все ответы собраны
// без кворума, истёк лимит времени или получен ответ с более высоким
// термом, узел возвращается в состояние ведомого.
func (cm *ConsensusModule) runPreCandidate() {
	cm.mu.Lock()
	if cm.cmState.state != Follower && cm.cmState.state != PreCandidate && cm.cmState.state != Candidate {
		cm.mu.Unlock()
		return
	}
	cm.cmState.state = PreCandidate
	if traceEnabled(_traceLevelKeyEvents) {
		cm.traceLogfLocked(
			"becomes PreCandidate; term=%d, len(log)=%d",
			cm.cmState.currentTerm, len(cm.cmState.log),
		)
	}

	cfg := cm.cmState.configurations.latest
	voters := voterIDs(cfg)
	voterCount := len(voters)

	// Одиночный узел: PreVote не нужен, сразу выборы.
	if voterCount <= 1 {
		cm.startElectionLocked()
		cm.mu.Unlock()
		return
	}

	proposedTerm := cm.cmState.currentTerm + 1
	cm.mu.Unlock()

	// Канал для сбора ответов.
	preVoteRespCh := make(chan *RequestPreVoteReply, voterCount-1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Отправить RequestPreVote параллельно всем голосующим (кроме себя).
	for _, s := range cfg.ConfigServers {
		peerID := int(s.ID)
		if peerID == cm.id {
			continue
		}
		if s.Suffrage != Voter {
			continue
		}
		cm.goSpawn(func() {
			cm.sendPreVoteToPeer(ctx, peerID, proposedTerm, preVoteRespCh)
		})
	}

	cm.collectPreVoteReplies(voterCount, preVoteRespCh)
}

// sendPreVoteToPeer отправляет соседу запрос RequestPreVote с предлагаемым
// термом выборов. Вызов транспорта выполняется без удержания cm.mu.
// При ошибке contract.ErrNotImplemented голос считается предоставленным.
// Отсутствие транспорта и другие ошибки считаются отказом.
//
// Отмена контекста позволяет прекратить ожидание отправки ответа
// в канал. На выполняющийся вызов транспорта она не влияет.
func (cm *ConsensusModule) sendPreVoteToPeer(
	ctx context.Context,
	peerID, proposedTerm int,
	respCh chan<- *RequestPreVoteReply,
) {
	cm.mu.Lock()
	lastLogIndex, lastLogTerm := cm.lastLogIndexAndTermLocked()
	savedTerm := cm.cmState.currentTerm
	cm.mu.Unlock()

	if cm.transport == nil {
		if traceEnabled(_traceLevelKeyEvents) {
			cm.traceLogf("runPreCandidate: transport is nil, cannot send to %d", peerID)
		}
		select {
		case respCh <- &RequestPreVoteReply{
			RPCHeader:   RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: cm.id},
			Term:        savedTerm,
			VoteGranted: false,
		}:
		case <-ctx.Done():
		}
		return
	}

	args := RequestPreVoteArgs{
		RPCHeader: RPCHeader{
			ProtocolVersion: ProtocolVersion,
			ServerID:        cm.id,
		},
		Term:         proposedTerm,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}

	if traceEnabled(_traceLevelPreVote) {
		cm.traceLogf("sending RequestPreVote to %d: %+v", peerID, args)
	}
	reply, err := cm.transport.RequestPreVote(ServerID(peerID), args)
	if err != nil {
		if traceEnabled(_traceLevelPreVote) {
			cm.traceLogf("RequestPreVote to %d failed: %v", peerID, err)
		}
		var resp *RequestPreVoteReply
		if err == contract.ErrNotImplemented {
			// Если транспорт не поддерживает PreVote, считаем голос
			// предоставленным.
			resp = &RequestPreVoteReply{
				RPCHeader:   RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: cm.id},
				Term:        savedTerm,
				VoteGranted: true,
			}
		} else {
			resp = &RequestPreVoteReply{
				RPCHeader:   RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: cm.id},
				Term:        savedTerm,
				VoteGranted: false,
			}
		}
		select {
		case respCh <- resp:
		case <-ctx.Done():
		}
		return
	}
	select {
	case respCh <- &reply:
	case <-ctx.Done():
	}
}

// collectPreVoteReplies собирает ответы на предварительное голосование.
// Каждый ответ увеличивает votersResponded. Счётчик grantedVotes уже
// учитывает голос за себя. Голос соседа учитывается после проверки роли
// узла и терма ответа.
//
// При кворуме вызывается startElectionAfterPreVote. При большем терме,
// истечении времени ожидания или получении всех ответов без кворума
// узел переходит из PreCandidate в состояние ведомого. При остановке
// узла сбор прекращается.
//
//nolint:gocognit // проверки уровня механически повышают метрики, логика не меняется
func (cm *ConsensusModule) collectPreVoteReplies(
	voterCount int,
	respCh <-chan *RequestPreVoteReply,
) {
	grantedVotes := 1 // голос за себя
	neededVotes := quorumSize(voterCount)
	votersResponded := 0
	totalVoters := voterCount - 1

	timeout := time.After(cm.electionTimeout())

	// Собирать ответы от соседей.
	for votersResponded < totalVoters {
		select {
		case reply := <-respCh:
			votersResponded++
			cm.mu.Lock()
			if cm.cmState.state != PreCandidate {
				if traceEnabled(_traceLevelPreVote) {
					cm.traceLogfLocked(
						"runPreCandidate: state changed to %s, bailing out",
						cm.cmState.state,
					)
				}
				cm.mu.Unlock()
				return
			}
			if reply.Term > cm.cmState.currentTerm {
				if traceEnabled(_traceLevelPreVote) {
					cm.traceLogfLocked("runPreCandidate: found higher term %d", reply.Term)
				}
				cm.becomeFollowerLocked(reply.Term)
				cm.mu.Unlock()
				return
			}
			cm.mu.Unlock()
			if reply.VoteGranted {
				grantedVotes++
				if traceEnabled(_traceLevelPreVote) {
					cm.traceLogf(
						"runPreCandidate: granted vote from peer, total=%d, needed=%d",
						grantedVotes, neededVotes,
					)
				}
				if grantedVotes >= neededVotes {
					cm.startElectionAfterPreVote(grantedVotes)
					return
				}
			}
		case <-timeout:
			cm.mu.Lock()
			if cm.cmState.state == PreCandidate {
				if traceEnabled(_traceLevelPreVote) {
					cm.traceLogfLocked(
						"runPreCandidate: pre-vote timeout, returning to follower",
					)
				}
				cm.becomeFollowerLocked(cm.cmState.currentTerm)
			}
			cm.mu.Unlock()
			return
		case <-cm.shutdownCh:
			return
		}

		// После обработки всех ответов пересчитать необходимые голоса.
		if votersResponded >= totalVoters && grantedVotes < neededVotes {
			cm.mu.Lock()
			if cm.cmState.state == PreCandidate {
				if traceEnabled(_traceLevelPreVote) {
					cm.traceLogfLocked(
						"runPreCandidate: pre-vote lost (%d/%d), returning to follower",
						grantedVotes, neededVotes,
					)
				}
				cm.becomeFollowerLocked(cm.cmState.currentTerm)
			}
			cm.mu.Unlock()
			return
		}
	}
}

// startElectionAfterPreVote выжидает случайную паузу без удержания cm.mu.
// Затем под блокировкой проверяет роль узла и начинает выборы, только
// если узел остался в состоянии PreCandidate.
func (cm *ConsensusModule) startElectionAfterPreVote(grantedVotes int) {
	// Jitter перед выборами, чтобы одновременно несколько узлов
	// не перешли в Candidate с одинаковым term (split vote).
	time.Sleep(time.Duration(rand.Intn(_preVoteJitterMs)) * time.Millisecond)
	cm.mu.Lock()
	if cm.cmState.state == PreCandidate {
		if traceEnabled(_traceLevelPreVote) {
			cm.traceLogfLocked(
				"runPreCandidate: won pre-vote with %d votes, starting election",
				grantedVotes,
			)
		}
		cm.startElectionLocked()
	}
	cm.mu.Unlock()
}

// electionTimeoutLocked выбирает лимит времени ожидания выборов
// с шагом 1 мс от базового значения до удвоенного, исключая верхнюю
// границу. Если cm.reelectionTimeout меньше 1 мс, используется
// DefaultReelectionTimeout.
//
// При включённом _forcedReelectionHook с вероятностью 1/3 сразу
// возвращается базовое значение. В остальных случаях действует
// обычный случайный выбор, при котором тоже возможна нулевая добавка.
// Требует удержания cm.mu.
func (cm *ConsensusModule) electionTimeoutLocked() time.Duration {
	d := cm.reelectionTimeout
	if d < time.Millisecond {
		d = DefaultReelectionTimeout
	}
	base := d
	// Если установлен хук форсирования выборов, в трети случаев вернуть
	// ровно базу: намеренно частое совпадение тайм-аутов разных узлов
	// вызывает коллизии и рост числа перевыборов.
	if _forcedReelectionHook.Load() && rand.Intn(3) == 0 {
		return base
	}
	return base + time.Duration(rand.Intn(int(base/time.Millisecond)))*time.Millisecond
}

// electionTimeout возвращает лимит времени ожидания выборов.
// Метод сам захватывает cm.mu, поэтому его вызывают без этой блокировки.
func (cm *ConsensusModule) electionTimeout() time.Duration {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	return cm.electionTimeoutLocked()
}

// timeoutNow обрабатывает запрос на немедленные выборы.
// Только ведомый принимает запрос. Он останавливает прежний таймер,
// отмечает передачу лидерства и начинает выборы без предварительного
// голосования. В ответе ведомый сообщает новый терм. Узел в другой
// роли возвращает отказ и текущий терм.
func (cm *ConsensusModule) timeoutNow(rpc RPC, req *TimeoutNowRequest) {
	startTimeNow := time.Now()
	defer func() { cm.latency.timeoutNowRequest.observe(time.Since(startTimeNow)) }()
	if traceEnabled(_traceLevelKeyEvents) {
		cm.traceLogf("received TimeoutNow from %d", req.ServerID)
	}

	// Уже лидер — no-op.
	cm.mu.Lock()
	if cm.cmState.state == Leader {
		term := cm.cmState.currentTerm
		cm.mu.Unlock()
		rpc.RespChan <- RPCResponse{
			Reply: &TimeoutNowResponse{
				RPCHeader: RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: cm.id},
				Success:   false,
				Term:      term,
			},
		}
		return
	}
	// Если не лидер, проверяем только состояние Follower (Candidate/PreCandidate
	// не могут получить TimeoutNow).
	if cm.cmState.state != Follower {
		cm.mu.Unlock()
		rpc.RespChan <- RPCResponse{
			Reply: &TimeoutNowResponse{
				RPCHeader: RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: cm.id},
				Success:   false,
				Term:      cm.cmState.currentTerm,
			},
		}
		return
	}

	// Форсированная остановка текущего election timer.
	select {
	case <-cm.cmState.electionTimerDone:
	default:
		close(cm.cmState.electionTimerDone)
	}
	cm.cmState.electionTimerDone = make(chan struct{})
	cm.cmState.candidateFromLeadershipTransfer.Store(true)
	if traceEnabled(_traceLevelLoops) {
		cm.traceLogfLocked("candidateFromLeadershipTransfer set to true (cm.id=%d)", cm.id)
	}

	// Запускаем форсированные выборы немедленно, без ожидания election timeout.
	// cm.mu удерживается, что гарантирует атомарность.
	cm.startElectionLocked()
	newTerm := cm.cmState.currentTerm
	if traceEnabled(_traceLevelLoops) {
		cm.traceLogfLocked(
			"started immediate election after TimeoutNow, term=%d (cm.id=%d)",
			newTerm, cm.id,
		)
	}
	cm.mu.Unlock()

	rpc.RespChan <- RPCResponse{
		Reply: &TimeoutNowResponse{
			RPCHeader: RPCHeader{ProtocolVersion: ProtocolVersion, ServerID: cm.id},
			Success:   true,
			Term:      newTerm,
		},
	}
}
