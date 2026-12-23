package raft

import (
	"fmt"
	"log"
	"time"
)

// replicationPlan задаёт действие при очередной попытке репликации для соседа.
type replicationPlan int

const (
	// _replicationSkip — активна задержка повторов, попытка пропускается.
	_replicationSkip replicationPlan = iota
	// _replicationSnapshot — prev попадает в промежуток между снимком и журналом.
	_replicationSnapshot
	// _replicationAppend — отправлять AppendEntries.
	_replicationAppend
)

// _minReplicationBackoff — нижняя граница потолка задержки повторов
// репликации на каждого соседа (1000 мс). Потолок вычисляется как
// max(_minReplicationBackoff, _replicationBackoffHeartbeats × база):
// не менее секунды; при пульсе длиннее 33 мс потолок равен 30 пульсам.
// Объявлены на уровне пакета, а не внутри функции, чтобы тестовые бюджеты
// ожидания схождения кластера выводились из них, а не дублировали константу.
const _minReplicationBackoff = 1000 * time.Millisecond

// _replicationBackoffHeartbeats — коэффициент потолка задержки повторов
// репликации, выраженный в пульсах: 30. На пульсе по умолчанию (33 мс)
// 30·33 = 990 мс < 1000 мс, поэтому потолок упирается в нижнюю границу
// и равен ровно 1000 мс.
const _replicationBackoffHeartbeats = 30

// nextIndexArgsEntries возвращает nextIndex соседа, параметры AppendEntries,
// копию отправляемой части журнала и признак необходимости снимка.
//
// Для предыдущей записи метод ищет терм в журнале или на границе снимка.
// Если её индекс неотрицателен, а терм неизвестен, snapshotNeeded равен true.
// При nextIndex за концом журнала записи в запрос не включаются.
//
// Метод сам захватывает и освобождает cm.mu.
func (cm *ConsensusModule) nextIndexArgsEntries(
	peerID, savedCurrentTerm int,
) (int, AppendEntriesArgs, []LogEntry, bool) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	ni := cm.leaderState.nextIndex[peerID]
	prevLogIndex := ni - 1
	prevLogTerm := -1
	if 0 <= prevLogIndex && prevLogIndex <= cm.cmState.lastLogIndex {
		prevLogTerm = cm.lookupTermLocked(prevLogIndex)
	}

	// Если терм для prevLogIndex неизвестен — нужен снимок: иначе ведомый отвергнет AE.
	snapshotNeeded := prevLogIndex >= 0 && prevLogTerm == -1
	var entries []LogEntry
	if ni <= cm.cmState.lastLogIndex {
		pos := cm.logPositionLocked(ni)

		// Defensive check: если позиция вне диапазона — логируем аномалию и возвращаем пустой срез.
		if pos < len(cm.cmState.log) {
			entries = append([]LogEntry{}, cm.cmState.log[pos:]...)
		} else if traceEnabled(_traceLevelLoops) {
			cm.traceLogfLocked(
				"nextIndexArgsEntries: logPositionLocked(%d) out of range (len=%d)",
				ni, len(cm.cmState.log),
			)
		}
	}
	return ni, AppendEntriesArgs{
		RPCHeader: RPCHeader{
			ProtocolVersion: ProtocolVersion,
			ServerID:        cm.id,
		},
		Term:         savedCurrentTerm,
		LeaderID:     cm.id,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: cm.cmState.commitIndex,
	}, entries, snapshotNeeded
}

// prevInSnapshotHoleLocked проверяет, что индекс prev неотрицателен,
// меньше first и отличается от lastSnapshotIndex. На границе снимка
// терм известен из его метаданных.
// Требует удержания cm.mu.
func (cm *ConsensusModule) prevInSnapshotHoleLocked(prev, first int) bool {
	return prev >= 0 && prev != cm.cmState.lastSnapshotIndex && prev < first
}

// planReplication выбирает действие для очередной попытки репликации.
// Пока действует задержка после транспортной ошибки, метод пропускает
// попытку. Время последней отправки при этом не меняется, иначе каждый
// пульс продлевал бы задержку.
//
// first равен индексу первой записи журнала или lastSnapshotIndex + 1
// при пустом журнале. Если есть хранилище снимков, метод выбирает снимок
// при 0 ≤ prev < first и prev ≠ lastSnapshotIndex, где prev = nextIndex − 1.
// В остальных случаях метод выбирает AppendEntries.
//
// Метод сам захватывает и освобождает cm.mu.
func (cm *ConsensusModule) planReplication(peerID, savedCurrentTerm int) replicationPlan {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	// Пропуск действует только для текущего лидерства: запоздавшие горутины
	// прошлых термов не влияют на состояние нового лидера.
	if cm.replicationBackoffActiveLocked(peerID, savedCurrentTerm) {
		return _replicationSkip
	}
	first := cm.cmState.lastSnapshotIndex + 1
	if len(cm.cmState.log) > 0 {
		first = cm.cmState.log[0].Index
	}
	prev := cm.leaderState.nextIndex[peerID] - 1
	if !IsNilInterface(cm.snapshotStore) && cm.prevInSnapshotHoleLocked(prev, first) {
		return _replicationSnapshot
	}
	return _replicationAppend
}

// recordAttemptIfLeader фиксирует момент реальной попытки отправки RPC соседу,
// если узел всё ещё лидер терма savedCurrentTerm: запоздавшие горутины прошлых
// термов состояние не трогают.
// Самостоятельно захватывает и освобождает cm.mu.
func (cm *ConsensusModule) recordAttemptIfLeader(peerID, savedCurrentTerm int) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.isLeaderForTermLocked(savedCurrentTerm) {
		cm.recordAttemptLocked(peerID)
	}
}

// incReplFailuresIfLeader учитывает транспортную ошибку по соседу, если узел
// всё ещё лидер терма savedCurrentTerm. Задержка повторов включается только
// транспортными ошибками; логический отказ AppendEntries её не вызывает.
// Самостоятельно захватывает и освобождает cm.mu.
func (cm *ConsensusModule) incReplFailuresIfLeader(peerID, savedCurrentTerm int) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.isLeaderForTermLocked(savedCurrentTerm) {
		cm.incReplFailuresLocked(peerID)
	}
}

// isLeaderForTermLocked сообщает, остаётся ли узел лидером терма term.
// Терм ответа соседа вызывающий код проверяет отдельно.
// Требует удержания cm.mu.
func (cm *ConsensusModule) isLeaderForTermLocked(term int) bool {
	return cm.cmState.state == Leader && cm.cmState.currentTerm == term
}

// leaderSendAEsToPeer выполняет одну попытку репликации для соседа.
// Пока действует задержка, метод пропускает попытку. Если терм предыдущей
// записи неизвестен и есть хранилище снимков, метод вызывает
// leaderSendSnapshot. Иначе он отправляет AppendEntries и обрабатывает ответ.
//
// dispatchEpoch задаёт последнюю эпоху проверки лидерства на момент
// запуска горутины. Ответ на AppendEntries может подтвердить только
// запросы этой и более ранних эпох.
//
// При ownsInflight == true горутина сбрасывает флаг inflightAE соседа
// при выходе, если флаг ещё существует. Затем она может повторить проверку
// лидерства для новых запросов, если попытка не была пропущена.
func (cm *ConsensusModule) leaderSendAEsToPeer(peerID, savedCurrentTerm int, dispatchEpoch uint64, ownsInflight bool) {
	// Решение предотправочной фазы снимается до объявления defer: defer
	// должен знать, завершилась ли горутина веткой _replicationSkip, чтобы не
	// выполнять перерассылку при активной задержке повторов.
	plan := cm.planReplication(peerID, savedCurrentTerm)
	defer func() {
		cm.mu.Lock()
		if ownsInflight && cm.inflightPresentLocked(peerID) {
			cm.leaderState.inflightAE[peerID].Store(false)
			// Немедленная перерассылка при неудовлетворённом verify-запросе:
			// только владелец флага и только вне ветки задержки повторов.
			if plan != _replicationSkip {
				cm.redispatchVerifyIfPendingLocked(peerID, savedCurrentTerm, dispatchEpoch)
			}
		}
		cm.mu.Unlock()
	}()

	switch plan {
	case _replicationSkip:
		return
	case _replicationSnapshot:
		cm.leaderSendSnapshot(peerID, savedCurrentTerm)
		return
	case _replicationAppend:
		// Продолжение метода: подготовка запроса и отправка.
	}

	ni, args, entries, snapshotNeeded := cm.nextIndexArgsEntries(peerID, savedCurrentTerm)
	// Если терм для PrevLogIndex неизвестен, отправить снимок: AppendEntries
	// будет гарантированно отвергнут ведомым. Проверка повторная: состояние
	// могло измениться после освобождения блокировки предотправочной фазы.
	if snapshotNeeded && !IsNilInterface(cm.snapshotStore) {
		cm.leaderSendSnapshot(peerID, savedCurrentTerm)
		return
	}
	if traceEnabled(_traceLevelReplication) {
		cm.traceLogf("sending AppendEntries to %v: ni=%d, args=%+v", peerID, ni, args)
	}
	cm.recordAttemptIfLeader(peerID, savedCurrentTerm)
	cm.countAEOutbound(peerID)

	reply, err := cm.transport.AppendEntries(ServerID(peerID), args)
	if err != nil {
		cm.incReplFailuresIfLeader(peerID, savedCurrentTerm)
		return
	}
	cm.handleAEReply(peerID, savedCurrentTerm, ni, len(entries), reply, dispatchEpoch)
}

// inflightPresentLocked сообщает, существуют ли карта inflightAE и флаг
// соседа в ней. nil-значения защищают от изменения конфигурации: сосед
// мог быть исключён из состава кластера, пока выполнялась горутина
// репликации. Существование флага не даёт права его сбрасывать: флаг
// захватывается только через CompareAndSwap(false, true), сброс
// выполняет только горутина-владелец.
// Требует удержания cm.mu.
func (cm *ConsensusModule) inflightPresentLocked(peerID int) bool {
	return cm.leaderState.inflightAE != nil && cm.leaderState.inflightAE[peerID] != nil
}

// redispatchVerifyIfPendingLocked повторно запускает репликацию, если
// в очереди есть запрос проверки лидерства с эпохой позже dispatchEpoch.
// Ответ на предыдущий запрос AppendEntries для него уже не учитывается.
//
// Узел должен оставаться лидером того же терма. Для каждого соседа
// действует минимальный интервал verifyRedispatchMinInterval.
// Только после захвата флага inflightAE метод запускает горутину
// с текущей эпохой и назначает время следующей допустимой попытки.
// Требует удержания cm.mu.
func (cm *ConsensusModule) redispatchVerifyIfPendingLocked(peerID, savedCurrentTerm int, dispatchEpoch uint64) {
	if !cm.inflightPresentLocked(peerID) {
		return
	}
	// Условие перерассылки — все три одновременно: узел всё ещё лидер того же
	// терма и есть verify, поставленный позже отправки завершившегося AE.
	if !cm.isLeaderForTermLocked(savedCurrentTerm) {
		return
	}
	if !hasPendingVerifyAfterEpochLocked(cm.leaderState.pendingVerify, dispatchEpoch) {
		return
	}
	// Окно троттлинга: не более одной перерассылки соседу за минимальный
	// интервал. Метка ставится только при фактической перерассылке, поэтому
	// неуспешный CAS (флаг занят другим путём) окно не закрывает — чужая
	// отправка без фактической рассылки не должна подавлять перерассылку.
	now := time.Now()
	if !now.After(cm.leaderState.nextVerifyRedispatchAt[peerID]) {
		cm.counters.verifyRedispatchSuppressed = incPeerCountLocked(cm.counters.verifyRedispatchSuppressed, peerID)
		return
	}
	// Свежая эпоха под той же блокировкой: не меньше эпохи любого текущего
	// запроса, поэтому ответ перерассланного AE покрывает все pendingVerify.
	newDispatchEpoch := cm.leaderState.verifyEpoch
	if !cm.leaderState.inflightAE[peerID].CompareAndSwap(false, true) {
		return
	}
	cm.goSpawnLocked(func() {
		cm.leaderSendAEsToPeer(peerID, savedCurrentTerm, newDispatchEpoch, true)
	})
	// Метка окна и счётчик перерассылок — только при фактическом запуске
	// горутины: неуспешный CAS выше вернулся бы до этой точки.
	cm.leaderState.nextVerifyRedispatchAt[peerID] = now.Add(cm.verifyRedispatchMinInterval)
	cm.counters.verifyRedispatched = incPeerCountLocked(cm.counters.verifyRedispatched, peerID)
}

// hasPendingVerifyAfterEpochLocked сообщает, есть ли в очереди запрос
// проверки лидерства с эпохой позже dispatchEpoch.
// Требует удержания cm.mu.
func hasPendingVerifyAfterEpochLocked(pending []*verifyFuture, dispatchEpoch uint64) bool {
	for _, vf := range pending {
		if vf.epoch > dispatchEpoch {
			return true
		}
	}
	return false
}

// countAEOutbound увеличивает счётчик попыток отправки AppendEntries соседу.
// Метод сам захватывает и освобождает cm.mu.
func (cm *ConsensusModule) countAEOutbound(peerID int) {
	cm.mu.Lock()
	cm.counters.aeSentPerPeer = incPeerCountLocked(cm.counters.aeSentPerPeer, peerID)
	cm.mu.Unlock()
}

// handleAEReply обрабатывает ответ AppendEntries. При большем терме узел
// становится ведомым. Индексы репликации можно изменять, только пока узел
// остаётся лидером терма отправки и терм ответа совпадает с ним.
//
// ni и sentEntries задают начальный индекс и число отправленных записей.
// dispatchEpoch ограничивает круг запросов проверки лидерства, для которых
// можно учесть ответ. Метод сам захватывает и освобождает cm.mu.
func (cm *ConsensusModule) handleAEReply(
	peerID, savedCurrentTerm, ni, sentEntries int, reply AppendEntriesReply, dispatchEpoch uint64,
) {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	cm.recordPeerReplyLocked(peerID, savedCurrentTerm)
	if reply.Term > cm.cmState.currentTerm {
		if traceEnabled(_traceLevelReplication) {
			cm.traceLogfLocked("term out of date in heartbeat reply")
		}
		cm.becomeFollowerLocked(reply.Term)
		return
	}
	// Запоздавший ответ вытесненного лидерства состояние репликации не меняет:
	// терм отправки сверяется и с термом ответа, и с текущим термом лидера.
	// Без сверки с текущим термом успех прежнего лидерства применился бы к
	// свежим картам репликации нового лидерства, не сбрасывая при этом
	// счётчик транспортных ошибок (recordPeerReplyLocked сверяет текущий терм).
	if !cm.isLeaderForTermLocked(savedCurrentTerm) || savedCurrentTerm != reply.Term {
		return
	}
	if !reply.Success {
		cm.handleFailedAEReplyLocked(peerID, reply)
		return
	}
	cm.applyAESuccessLocked(peerID, ni, sentEntries)
	cm.countVerifyVotesLocked(peerID, dispatchEpoch)
}

// applyAESuccessLocked применяет успешный ответ AppendEntries к состоянию
// репликации соседа: nextIndex, matchIndex и продвижение индекса фиксации.
// ni и sentEntries сняты до отправки RPC и передаются по значению: nextIndex
// вычисляется от фактически отправленного диапазона, а не от текущего
// значения карты.
//
// Продвижение matchIndex и nextIndex — только вперёд: поздний или
// дублирующий ответ более старой отправки с меньшим ni+sentEntries не
// уменьшает значения. Это устраняет расхождение leaderState с фактическим
// состоянием соседа и лишние повторные отправки записей, которые сосед уже
// имеет. Продвижение индекса фиксации от отката защищено независимо от этой
// правки: commitmentTracker.setMatch игнорирует убывающие значения.
// Требует удержания cm.mu; блокировку не берёт и не снимает.
func (cm *ConsensusModule) applyAESuccessLocked(peerID, ni, sentEntries int) {
	newNextIndex := ni + sentEntries
	if newNextIndex <= cm.leaderState.nextIndex[peerID] {
		return
	}
	cm.leaderState.nextIndex[peerID] = newNextIndex
	cm.leaderState.matchIndex[peerID] = cm.leaderState.nextIndex[peerID] - 1

	cm.leaderState.commitmentTracker.setMatch(peerID, cm.leaderState.matchIndex[peerID], cm.lookupTermLocked)
	if traceEnabled(_traceLevelReplication) {
		cm.traceSprintfLocked(
			"AppendEntries reply from %d success: nextIndex := %v, matchIndex := %v; commitIndex := %d",
			peerID, cm.leaderState.nextIndex, cm.leaderState.matchIndex,
			cm.leaderState.commitmentTracker.getCommitIndex(),
		)
	}
}

// countVerifyVotesLocked учитывает голос соседа за запросы проверки
// лидерства с эпохой не позже dispatchEpoch, если у соседа есть право
// голоса. Запросы, набравшие кворум, завершаются и удаляются из очереди.
// Требует удержания cm.mu.
func (cm *ConsensusModule) countVerifyVotesLocked(peerID int, dispatchEpoch uint64) {
	if len(cm.leaderState.pendingVerify) == 0 || cm.cmState.state != Leader {
		return
	}
	for _, vf := range cm.leaderState.pendingVerify {
		// Голос учитывается только от узла с правом голоса текущей конфигурации
		// и только для ответов на AppendEntries, отправленных не раньше запроса.
		if hasVote(cm.cmState.configurations.latest, peerID) && vf.epoch <= dispatchEpoch {
			vf.vote(peerID, true)
		}
	}
	var remaining []*verifyFuture
	for _, vf := range cm.leaderState.pendingVerify {
		if vf.votes >= vf.quorumSize {
			vf.respond(nil)
			// Успешное завершение verify-запроса: знаменатель доли
			// «дождавшихся пульса». Запрос считается дождавшимся, если между
			// постановкой в очередь и завершением успел сработать тик пульса
			// (счётчик тиков строго вырос относительно значения при постановке).
			cm.counters.verifyCompleted++
			if cm.leaderState.heartbeatTicks > vf.enqueuedAtHeartbeat {
				cm.counters.verifyWaitedHeartbeat++
			}
		} else {
			remaining = append(remaining, vf)
		}
	}
	cm.leaderState.pendingVerify = remaining
}

// replicationBackoffActiveLocked сообщает, активна ли задержка повторов
// для попытки репликации текущего лидерства: с последней реальной
// попытки прошло меньше задержки, вычисленной по числу транспортных
// ошибок. База задержки — нормализованный пульс: нулевое или
// отрицательное значение heartbeatTimeout у CM, собранного напрямую в
// тесте, заменяется значением по умолчанию. Требует удержания cm.mu.
func (cm *ConsensusModule) replicationBackoffActiveLocked(peerID, savedCurrentTerm int) bool {
	if !cm.isLeaderForTermLocked(savedCurrentTerm) {
		return false
	}
	base := cm.heartbeatTimeout
	if base <= 0 {
		base = DefaultHeartbeatTimeout
	}
	delay := replicationBackoffDelay(base, cm.leaderState.replFailures[peerID])
	return delay > 0 && !cm.leaderState.lastAttempt[peerID].IsZero() &&
		time.Since(cm.leaderState.lastAttempt[peerID]) < delay
}

// handleFailedAEReplyLocked обрабатывает отказ AppendEntries от ведомого.
// Обновляет nextIndex с учётом ConflictIndex/ConflictTerm, если ответ
// логически возможен. Аномальные ответы (которые не могут улучшить прогресс
// репликации) игнорируются, но фиксируются в счётчиках и трассировке.
// Это защищает от деградации состояния репликации при некорректных ответах.
// Требует удержания cm.mu; блокировку не берёт и не снимает.
func (cm *ConsensusModule) handleFailedAEReplyLocked(peerID int, reply AppendEntriesReply) {
	// Счётчик отказов AE: «ведомый отвергает
	// AppendEntries?» — ключевой признак цикла IS↔AE-fail.
	cm.counters.appendEntriesRejected = incPeerCountLocked(cm.counters.appendEntriesRejected, peerID)
	newNi := reply.ConflictIndex
	if reply.ConflictTerm >= 0 {
		if lastIndex, ok := cm.cmState.termIndexMap[reply.ConflictTerm]; ok {
			newNi = lastIndex + 1
		}
	}
	// Предохранитель: отказ, результат которого не
	// может быть истинным (отрицательный ConflictIndex либо
	// новый nextIndex не больше доказанного сохранённого на диске префикса
	// matchIndex[peer]), не изменяет состояние репликации —
	// прецедент etcd/raft Progress.MaybeDecrTo. Аномалия
	// наблюдаема через счётчик и трассировку уровня 0.
	if reply.ConflictIndex < 0 || newNi <= cm.leaderState.matchIndex[peerID] {
		cm.counters.nextIndexRejectionIgnored = incPeerCountLocked(
			cm.counters.nextIndexRejectionIgnored, peerID,
		)
		if traceEnabled(_traceLevelKeyEvents) {
			cm.traceLogfLocked(
				"AppendEntries reply from %d rejected (impossible):"+
					" peer=%d term=%d ni=%d matchIndex=%d ConflictIndex=%d ConflictTerm=%d",
				peerID, peerID, reply.Term, newNi, cm.leaderState.matchIndex[peerID],
				reply.ConflictIndex, reply.ConflictTerm,
			)
		}
		return
	}
	cm.leaderState.nextIndex[peerID] = newNi
	if traceEnabled(_traceLevelReplication) {
		cm.traceLogfLocked("%s", failedAETrace(
			peerID, cm.leaderState.nextIndex[peerID], cm.leaderState.matchIndex[peerID],
			reply.ConflictIndex, reply.ConflictTerm,
		))
	}
}

// leaderSendAEs запускает репликацию для соседей из зафиксированной
// и последней конфигураций, если узел остаётся лидером. Для каждого
// соседа метод запускает отдельную горутину, только если удалось
// установить флаг inflightAE.
func (cm *ConsensusModule) leaderSendAEs() {
	cm.mu.Lock()
	if cm.cmState.state != Leader {
		cm.mu.Unlock()
		return
	}
	savedCurrentTerm := cm.cmState.currentTerm
	// Снимок эпохи верификации под cm.mu: ответы этих AE будут
	// голосами только для verify-запросов с epoch <= dispatchEpoch
	// (голоса привязываются к раунду рассылки).
	dispatchEpoch := cm.leaderState.verifyEpoch

	peers := make(map[int]struct{})
	for _, s := range cm.cmState.configurations.committed.ConfigServers {
		if int(s.ID) != cm.id {
			peers[int(s.ID)] = struct{}{}
		}
	}
	for _, s := range cm.cmState.configurations.latest.ConfigServers {
		if int(s.ID) != cm.id {
			peers[int(s.ID)] = struct{}{}
		}
	}

	for peerID := range peers {
		if cm.leaderState.inflightAE[peerID] == nil {
			continue
		}
		if cm.leaderState.inflightAE[peerID].CompareAndSwap(false, true) {
			cm.goSpawnLocked(func() {
				cm.leaderSendAEsToPeer(peerID, savedCurrentTerm, dispatchEpoch, true)
			})
		}
	}
	cm.mu.Unlock()
}

// leaderSendAEsToPeerIfIdle запускает репликацию для одного соседа
// при передаче лидерства. Как и leaderSendAEs, метод пропускает соседа,
// если флаг inflightAE отсутствует или уже установлен.
//
// Метод сам захватывает и освобождает cm.mu. Под этой блокировкой он
// запоминает эпоху проверки лидерства и устанавливает флаг.
// За сброс флага отвечает запущенная горутина.
func (cm *ConsensusModule) leaderSendAEsToPeerIfIdle(peerID, savedCurrentTerm int) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.leaderState.inflightAE[peerID] == nil {
		return
	}
	dispatchEpoch := cm.leaderState.verifyEpoch
	if cm.leaderState.inflightAE[peerID].CompareAndSwap(false, true) {
		cm.goSpawnLocked(func() {
			cm.leaderSendAEsToPeer(peerID, savedCurrentTerm, dispatchEpoch, true)
		})
	}
}

// newInstallSnapshotRequest собирает запрос InstallSnapshot из
// метаданных снимка и данных конфигурации для отправки отстающему
// соседу.
func (cm *ConsensusModule) newInstallSnapshotRequest(term int, meta *SnapshotMeta, cfgData []byte) InstallSnapshotRequest {
	req := InstallSnapshotRequest{
		RPCHeader: RPCHeader{
			ProtocolVersion: ProtocolVersion,
			ServerID:        cm.id,
		},
		Term:          term,
		LeaderID:      cm.id,
		LastLogIndex:  meta.Index,
		LastLogTerm:   meta.Term,
		Configuration: cfgData,
		ConfigIndex:   meta.ConfigIndex,
		DataSize:      meta.Size,
	}
	return req
}

// leaderSendSnapshot пытается передать соседу снимок через InstallSnapshot.
// Необходимость снимка определяется при выборе способа репликации или
// при повторной проверке терма предыдущей записи перед отправкой AppendEntries.
func (cm *ConsensusModule) leaderSendSnapshot(peerID, term int) {
	start := time.Now()
	defer func() {
		elapsed := time.Since(start)
		if traceEnabled(_traceLevelPreVote) {
			cm.traceLogf("leaderSendSnapshot elapsed %s", elapsed)
		}
	}()
	if traceEnabled(_traceLevelPreVote) {
		cm.traceLogf("leaderSendSnapshot peer %d: term=%d", peerID, term)
	}

	// Защита от nil-хранилища. Инвариант проверяется и в вызывающем коде
	// (leaderSendAEsToPeer), но при рефакторинге он может нарушиться,
	// а паника здесь упала бы в отдельной горутине без recover().
	if IsNilInterface(cm.snapshotStore) {
		if traceEnabled(_traceLevelPreVote) {
			cm.traceLogf("leaderSendSnapshot: snapshotStore is nil, cannot send to %d", peerID)
		}
		return
	}

	meta, reader, err := cm.openSnapshotForSend(term)
	if err != nil {
		if traceEnabled(_traceLevelKeyEvents) {
			cm.traceLogf("leaderSendSnapshot: cannot send snapshot to %d: err=%v, snapshots=%d", peerID, err, 0)
		}
		if cm.atomicStorage == nil {
			cm.mu.Lock()
			lastSnapshotIndex := cm.cmState.lastSnapshotIndex
			cm.mu.Unlock()
			if lastSnapshotIndex >= 0 && cm.snapshotCh != nil {
				select {
				case cm.snapshotCh <- struct{}{}:
				default:
				}
			}
		}
		return
	}
	defer func() {
		if err := reader.Close(); err != nil {
			log.Printf("raft: close outgoing snapshot: %v", err)
		}
	}()
	cfgData, err := EncodeConfiguration(meta.Configuration)
	if err != nil {
		log.Printf("raft: encode snapshot configuration: %v", err)
		return
	}

	req := cm.newInstallSnapshotRequest(term, meta, cfgData)

	// Фиксация момента реальной попытки и счётчик
	// отправленных снимков: «лидер повторно шлёт
	// снимок?» — инкремент на каждую реальную отправку через транспорт.
	cm.mu.Lock()
	if !cm.isLeaderForTermLocked(term) {
		cm.mu.Unlock()
		return
	}
	cm.recordAttemptLocked(peerID)
	cm.counters.installSnapshotSent = incPeerCountLocked(cm.counters.installSnapshotSent, peerID)
	cm.mu.Unlock()

	reply, err := cm.transport.InstallSnapshot(ServerID(peerID), req, reader)
	if err != nil {
		// Задержка повторов активируется только транспортными ошибками
		// для текущего лидерства.
		cm.mu.Lock()
		if cm.isLeaderForTermLocked(term) {
			cm.incReplFailuresLocked(peerID)
		}
		cm.mu.Unlock()
		return
	}
	// Сосед, догоняемый снимком, отвечает дольше одного пульса, но остаётся
	// живым: его ответ — такое же доказательство контакта, как ответ
	// AppendEntries. Сброс задержки повторов и применение результата
	// выполняются в одной критической секции: наблюдатель не может увидеть
	// несогласованную пару «matchIndex вырос, счётчик ошибок не сброшен».
	cm.mu.Lock()
	cm.recordPeerReplyLocked(peerID, term)
	if reply.Term > cm.cmState.currentTerm {
		cm.becomeFollowerLocked(reply.Term)
		cm.mu.Unlock()
		return
	}
	// Симметрия с путём AppendEntries (ветка успеха AE): запоздавший ответ
	// вытесненного лидерства состояние репликации не меняет — результат
	// применяется только в терме отправки, совпадающем с текущим.
	// Сверка с термом ответа сохранена как защита от несогласованного ответа
	// соседа: при Success:true протокол гарантирует reply.Term == term.
	if reply.Success && cm.isLeaderForTermLocked(term) && reply.Term == term {
		cm.leaderState.nextIndex[peerID] = meta.Index + 1
		cm.leaderState.matchIndex[peerID] = meta.Index
		// matchIndex = meta.Index означает сохранённое на диске владение префиксом
		// до meta.Index — ровно то, что гарантирует Success:true.
		// Проверка терма внутри setMatch работает через fallback
		// lookupTermLocked на lastSnapshotTerm.
		cm.leaderState.commitmentTracker.setMatch(peerID, meta.Index, cm.lookupTermLocked)
	}
	cm.mu.Unlock()
}

// failedAETrace формирует сообщение об отказе AppendEntries с новым
// значением nextIndex, текущим matchIndex и данными о конфликте.
func failedAETrace(peerID, nextIndex, matchIndex, conflictIndex, conflictTerm int) string {
	return fmt.Sprintf(
		"AppendEntries reply from %d !success: nextIndex := %d (ConflictIndex=%d, ConflictTerm=%d, matchIndex=%d)",
		peerID, nextIndex, conflictIndex, conflictTerm, matchIndex,
	)
}

// replicationBackoffDelay возвращает задержку перед следующей попыткой
// репликации для соседа. Без ошибок задержка равна нулю. Если число
// последовательных транспортных ошибок failures положительно, задержка
// равна base × 2^min(failures, 5) с верхней границей max(1 с, 30 × base).
//
// Вызывающий код передаёт положительный интервал base. При base = 33 мс
// задержка растёт по ступеням 66, 132, 264, 528 и 1000 мс.
func replicationBackoffDelay(base time.Duration, failures int) time.Duration {
	if failures <= 0 {
		return 0
	}
	ceiling := _minReplicationBackoff
	if proportional := _replicationBackoffHeartbeats * base; proportional > ceiling {
		ceiling = proportional
	}
	delay := base * time.Duration(1<<min(failures, 5))
	if delay > ceiling {
		delay = ceiling
	}
	return delay
}

// recordAttemptLocked фиксирует момент реальной попытки отправки RPC соседу.
// Требует удержания cm.mu.
func (cm *ConsensusModule) recordAttemptLocked(peerID int) {
	if cm.leaderState.lastAttempt == nil {
		cm.leaderState.lastAttempt = make(map[int]time.Time)
	}
	cm.leaderState.lastAttempt[peerID] = time.Now()
}

// recordPeerReplyLocked обрабатывает ответ соседа, полученный без
// транспортной ошибки: сбрасывает задержку повторов и отмечает контакт.
// Содержание ответа значения не имеет — доказательством живого соседа
// служит сам факт ответа. Состояние меняется только для текущего
// лидерства: term — терм, снятый до отправки RPC.
// Требует удержания cm.mu.
func (cm *ConsensusModule) recordPeerReplyLocked(peerID, term int) {
	if !cm.isLeaderForTermLocked(term) {
		return
	}
	cm.resetReplFailuresLocked(peerID)
	cm.recordContactLocked(peerID)
}

// recordContactLocked записывает текущее время как время последнего
// контакта с соседом. При добавлении соседа эта отметка даёт ему время
// на первый ответ.
// Требует удержания cm.mu.
func (cm *ConsensusModule) recordContactLocked(peerID int) {
	if cm.leaderState.lastContact == nil {
		cm.leaderState.lastContact = make(map[int]time.Time)
	}
	cm.leaderState.lastContact[peerID] = time.Now()
}

// incReplFailuresLocked увеличивает счётчик последовательных
// транспортных ошибок при обращении к соседу.
// Требует удержания cm.mu.
func (cm *ConsensusModule) incReplFailuresLocked(peerID int) {
	if cm.leaderState.replFailures == nil {
		cm.leaderState.replFailures = make(map[int]int)
	}
	cm.leaderState.replFailures[peerID]++
}

// resetReplFailuresLocked сбрасывает счётчик транспортных ошибок по соседу
// при любом RPC без ошибки транспорта — независимо от reply.Success.
// Требует удержания cm.mu.
func (cm *ConsensusModule) resetReplFailuresLocked(peerID int) {
	if cm.leaderState.replFailures != nil {
		cm.leaderState.replFailures[peerID] = 0
	}
}
