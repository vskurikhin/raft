package raft

import (
	"fmt"
	"sort"
	"time"
)

// lastLogIndexAndTermLocked возвращает кэшированный индекс и терм
// последней записи в журнале. Не вычисляет из len(cm.cmState.log).
// Требует удержания cm.mu.
func (cm *ConsensusModule) lastLogIndexAndTermLocked() (int, int) {
	return cm.cmState.lastLogIndex, cm.cmState.lastLogTerm
}

// logPositionLocked возвращает позицию в срезе cm.cmState.log для записи с данным Index.
// Использует бинарный поиск. Если запись не найдена, возвращает
// позицию первой записи с Index >= заданного (место для вставки).
// Требует удержания cm.mu.
func (cm *ConsensusModule) logPositionLocked(index int) int {
	return sort.Search(len(cm.cmState.log), func(i int) bool {
		return cm.cmState.log[i].Index >= index
	})
}

// lookupTermLocked возвращает терм для записи с указанным index.
// Использует бинарный поиск: после внедрения снимков позиция
// записи в cm.cmState.log может не совпадать с её индексом.
// Запись вне среза отвечает термом только если она граница снимка
// (lastSnapshotIndex), иначе результат -1.
// Требует удержания cm.mu.
func (cm *ConsensusModule) lookupTermLocked(index int) int {
	lo, hi := 0, len(cm.cmState.log)-1
	for lo <= hi {
		mid := (lo + hi) / 2
		switch {
		case cm.cmState.log[mid].Index == index:
			return cm.cmState.log[mid].Term
		case cm.cmState.log[mid].Index < index:
			lo = mid + 1
		default:
			hi = mid - 1
		}
	}
	// Fallback: запись может быть в снепшоте
	if index == cm.cmState.lastSnapshotIndex {
		return cm.cmState.lastSnapshotTerm
	}
	return -1
}

// rebuildLastLogLocked восстанавливает кэш lastLogIndex/lastLogTerm
// из текущего содержимого cm.cmState.log.
// Вызывается там, где журнал изменяется без setLastLogLocked:
// в обработке AppendEntries (вставка записей), при установке снимка
// (installSnapshotStateLocked) и при восстановлении из хранилища
// (restoreFromStorage, initStorage).
//
// Инвариант: при пустом срезе журнала последняя
// запись логического журнала — граница снимка, поэтому
// lastLogIndex/lastLogTerm берутся из lastSnapshotIndex/lastSnapshotTerm.
// Для свежего узла без снимка (lastSnapshotIndex == -1) поведение
// совпадает с прежним: (-1, -1).
// Требует удержания cm.mu.
func (cm *ConsensusModule) rebuildLastLogLocked() {
	if len(cm.cmState.log) > 0 {
		last := cm.cmState.log[len(cm.cmState.log)-1]
		cm.cmState.lastLogIndex = last.Index
		cm.cmState.lastLogTerm = last.Term
		return
	}
	cm.cmState.lastLogIndex = cm.cmState.lastSnapshotIndex
	cm.cmState.lastLogTerm = cm.cmState.lastSnapshotTerm
}

// rebuildTermIndexMapLocked перестраивает карту term→lastIndex из текущего cm.cmState.log.
// Вызывается там, где журнал переписывается, а не дописывается: в обработке
// AppendEntries (при добавлении или замене записей), при установке снимка,
// при восстановлении из хранилища и при сжатии (compactLogsLocked).
// Сложность O(n) по длине журнала.
// Требует удержания cm.mu.
func (cm *ConsensusModule) rebuildTermIndexMapLocked() {
	cm.cmState.termIndexMap = make(map[int]int)
	for _, entry := range cm.cmState.log {
		cm.cmState.termIndexMap[entry.Term] = entry.Index
	}
}

// setLastLogLocked обновляет кэш lastLogIndex/lastLogTerm.
// Единственная точка вызова — dispatchLogsLocked (добавление записей в
// журнал лидера); прочие изменения журнала идут через rebuildLastLogLocked.
// Требует удержания cm.mu.
func (cm *ConsensusModule) setLastLogLocked(index, term int) {
	cm.cmState.lastLogIndex = index
	cm.cmState.lastLogTerm = term
}

// compactLogsLocked удаляет записи из cm.cmState.log с Index < compactIndex.
// Гарантия минимум trailingLogs записей обеспечивается вызывающим при
// выборе compactIndex.
// Требует удержания cm.mu.
//
// Срез заменяется аллокацией нового массива (make+copy); in-place обрезка
// вида log = log[pos:] с переиспользованием прежнего массива не
// применяется.
func (cm *ConsensusModule) compactLogsLocked(compactIndex int) {
	if compactIndex <= 0 {
		return
	}
	pos := cm.logPositionLocked(compactIndex)
	if pos <= 0 {
		return
	}
	kept := make([]LogEntry, len(cm.cmState.log)-pos)
	copy(kept, cm.cmState.log[pos:])
	cm.cmState.log = kept
	// Уплотнение удаляет префикс, что не выражается заменой суффикса:
	// журнал переписывается целиком.
	cm.markLogRewriteDirtyLocked()
	// Уплотнение переписывает журнал, но не добавляет записей: период
	// отмечается с нулём добавлений.
	cm.dirty.mark(dirtyCauseCompact, 0)
	if pos > 0 {
		cm.rebuildTermIndexMapLocked()
	}
}

// dispatchLogs присваивает индексы и термы записям, добавляет их в журнал
// лидера (cm.cmState.log), помещает future в очередь inflight, продвигает
// индекс фиксации через commitmentTracker и применяет зафиксировавшиеся
// записи.
//
// Защищающий лимит незафиксированного хвоста: лидер, потерявший кворум,
// не наращивает журнал неограниченно — записи сверх _maxUncommittedEntries
// не записываются и получают ErrTooManyUncommittedEntries.
//
// Вызывается только из обработчика команд клиента цикла лидера
// (handleLeaderApplyBatch); после возврата обработчик вызывает leaderSendAEs
// для немедленной репликации.
//
// Остальные future получают ответ после фиксации (processLogs) либо при
// потере лидерства на выходе из цикла лидера.
func (cm *ConsensusModule) dispatchLogs(applyLogs []*logFuture) {
	cm.mu.Lock()

	// Защищающий лимит незафиксированного хвоста журнала: лидер, потерявший
	// кворум, не наращивает журнал неограниченно.
	if room := _maxUncommittedEntries - cm.uncommittedLogLenLocked(); room < len(applyLogs) {
		if room < 0 {
			room = 0
		}
		for _, f := range applyLogs[room:] {
			f.respond(ErrTooManyUncommittedEntries)
		}
		applyLogs = applyLogs[:room]
		if len(applyLogs) == 0 {
			cm.mu.Unlock()
			return
		}
	}

	cm.dispatchLogsLocked(applyLogs)

	// Защита от nil cm.cmState.log после dispatchLogsLocked. В нормальном состоянии
	// append гарантирует non-nil срез, но defensive check предотвращает
	// панику в commitmentTracker.commit при нарушении инварианта.
	if cm.cmState.log == nil {
		for _, f := range applyLogs {
			f.respond(ErrLeadershipLost)
		}
		cm.mu.Unlock()
		return
	}

	// Продвигаем commitIndex через commitmentTracker.
	// Для single-node кластера это приводит к немедленной фиксации.
	// Для multi-node кластера учитываются matchIndex всех peer-ов.
	cm.leaderState.commitmentTracker.commit(cm.cmState.lastLogIndex, cm.lookupTermLocked)
	savedCommitIndex := cm.cmState.commitIndex
	newCommitIdx := cm.leaderState.commitmentTracker.getCommitIndex()
	if newCommitIdx > cm.cmState.commitIndex {
		if traceEnabled(_traceLevelProgress) {
			cm.traceLogfLocked("leader sets commitIndex := %d", newCommitIdx)
		}
		cm.cmState.commitIndex = newCommitIdx
	}
	newCommitIndex := cm.cmState.commitIndex
	cm.mu.Unlock()

	if newCommitIndex > savedCommitIndex {
		cm.processLogs(newCommitIndex)
	}
}

// dispatchLogsLocked — ядро dispatchLogs без захвата блокировки: присваивает
// индексы и термы, приписывает группу к журналу, обновляет кэш
// lastLogIndex/lastLogTerm, помечает журнал незаписанным с первой новой
// записи, сохраняет его и регистрирует future в inflight и собственный
// matchIndex.
//
// Помимо dispatchLogs вызывается при добавлении конфигурационной записи
// (prepareConfigurationAppend) и noop-записи при утверждении лидерства
// (startLeaderLocked).
// Требует удержания cm.mu.
func (cm *ConsensusModule) dispatchLogsLocked(applyLogs []*logFuture) {
	term := cm.cmState.currentTerm
	lastIndex := cm.cmState.lastLogIndex
	// Первый изменённый индекс — начало пакета:
	// суффикс сохранения начинается с первой добавленной записи.
	firstNewIndex := lastIndex + 1
	now := time.Now()
	for _, f := range applyLogs {
		f.dispatch = now
		lastIndex++
		f.log.Index = lastIndex
		f.log.Term = term
		cm.cmState.termIndexMap[term] = lastIndex
		cm.cmState.log = append(cm.cmState.log, f.log)
	}
	cm.setLastLogLocked(lastIndex, term)
	cm.markLogSuffixDirtyLocked(firstNewIndex)
	// Добавления — длина фактически добавленного пакета, не разность
	// индексов: замена суффикса считается по реально приписанному срезу.
	cm.dirty.mark(dirtyCauseLeaderAppend, int64(len(applyLogs)))
	cm.persistToStorageLocked(persistSourceLeaderAppend)
	cm.leaderState.matchIndex[cm.id] = lastIndex

	for _, f := range applyLogs {
		cm.leaderState.inflight[f.log.Index] = f
	}
}

// processConfigurationLogEntry обрабатывает LogConfiguration запись
// на ведомом при репликации: поднимает актуальную (latest) конфигурацию
// в зафиксированную и устанавливает декодированную конфигурацию в latest
// с индексом записи.
func (cm *ConsensusModule) processConfigurationLogEntry(entry *LogEntry) {
	cfg, err := DecodeConfiguration(entry.Data)
	if err != nil {
		return
	}
	cm.cmState.configurations.committed = cm.cmState.configurations.latest
	cm.cmState.configurations.committedIndex = cm.cmState.configurations.latestIndex
	cm.cmState.configurations.latest = cfg
	cm.cmState.configurations.latestIndex = entry.Index
}

// processLogConflict вызывается при конфликте логов (перезаписи) в
// AppendEntries. Если конфликт затрагивает latest конфигурацию,
// откатываем её до committed.
func (cm *ConsensusModule) processLogConflict(conflictIndex int) {
	if conflictIndex <= cm.cmState.configurations.latestIndex && conflictIndex > 0 {
		cm.cmState.configurations.latest = cm.cmState.configurations.committed
		cm.cmState.configurations.latestIndex = cm.cmState.configurations.committedIndex
	}
}

// rebuildConfigurations восстанавливает конфигурации из журнала после
// загрузки из хранилища. Сканирует лог в поиске LogConfiguration записей.
func (cm *ConsensusModule) rebuildConfigurations() {
	cm.setInitialConfiguration()
	for i, entry := range cm.cmState.log {
		if entry.Type != LogConfiguration {
			continue
		}
		cfg, err := DecodeConfiguration(entry.Data)
		if err != nil {
			continue
		}
		cm.cmState.configurations.committed = cm.cmState.configurations.latest
		cm.cmState.configurations.committedIndex = cm.cmState.configurations.latestIndex
		cm.cmState.configurations.latest = cfg
		cm.cmState.configurations.latestIndex = i
	}
}

// setInitialConfiguration создаёт начальную конфигурацию из собственного
// ID узла и peerIds. Все серверы становятся голосующими.
func (cm *ConsensusModule) setInitialConfiguration() {
	servers := make([]ConfigServer, 0, len(cm.peerIds)+1)
	servers = append(servers, ConfigServer{
		ID:       ServerID(cm.id),
		Address:  ServerAddress(fmt.Sprintf("%d", cm.id)),
		Suffrage: Voter,
	})
	for _, peerID := range cm.peerIds {
		servers = append(servers, ConfigServer{
			ID:       ServerID(peerID),
			Address:  ServerAddress(fmt.Sprintf("%d", peerID)),
			Suffrage: Voter,
		})
	}
	cfg := Configuration{ConfigServers: servers}
	cm.cmState.configurations = configurations{
		committed:      cfg,
		committedIndex: 0,
		latest:         cfg,
		latestIndex:    0,
	}
}
