package raft

import (
	"fmt"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// applyBatch передаёт все команды LogCommand одним вызовом ApplyBatch.
// Служебные записи получают результат nil без вызова машины состояний.
// Если число ответов отличается от числа команд, ошибка
// ErrBatchFSMResponseMismatch возвращается только для команд.
func (cm *ConsensusModule) applyBatch(fsm BatchingFSM, batch []*commitTuple) {
	var logs []*LogEntry
	var futures []*logFuture
	var nonCmdFutures []*logFuture
	for _, ct := range batch {
		if ct.log.Type != LogCommand {
			if ct.future != nil {
				nonCmdFutures = append(nonCmdFutures, ct.future)
			}
			continue
		}
		logs = append(logs, ct.log)
		futures = append(futures, ct.future)
	}
	for _, f := range nonCmdFutures {
		f.response = nil
		f.respond(nil)
	}
	if len(logs) == 0 {
		return
	}
	responses := fsm.ApplyBatch(logs)
	if len(responses) != len(logs) {
		// Внешний FSM нарушил контракт BatchingFSM: число ответов не
		// совпадает с числом записей. Нельзя доверять частичному
		// результату, поэтому FSM-ответы не интерпретируются. Отвечаем
		// ошибкой во все future батча (они ещё не отвечены — noop/non-command
		// записи обработаны раньше и в срез futures не входят) и выходим:
		// runFSM продолжает жить, следующие батчи обрабатываются как обычно.
		err := fmt.Errorf("%w: got %d, want %d",
			ErrBatchFSMResponseMismatch, len(responses), len(logs))
		for _, f := range futures {
			if f != nil {
				f.respond(err)
			}
		}
		return
	}
	for i, f := range futures {
		if f != nil {
			f.response = responses[i]
			f.respond(nil)
		}
	}
}

// applySingle вызывает Apply отдельно для каждой записи LogCommand.
// Служебные записи получают результат nil без вызова машины состояний.
func (cm *ConsensusModule) applySingle(batch []*commitTuple) {
	for _, ct := range batch {
		if ct.log.Type != LogCommand {
			if ct.future != nil {
				ct.future.response = nil
				ct.future.respond(nil)
			}
			continue
		}
		resp := cm.fsm.Apply(ct.log)
		if ct.future != nil {
			ct.future.response = resp
			ct.future.respond(nil)
		}
	}
}

// processLogs передаёт в runFSM записи от lastApplied + 1 до commitIndex,
// не выходя за текущий индекс фиксации. Каждая группа содержит
// не более _maxApplyBatchSize записей.
//
// Метод продвигает lastApplied до отправки записей. Индекс fsmAppliedIndex
// продвигается после их обработки в runFSM.
// Вызывается без удержания cm.mu.
func (cm *ConsensusModule) processLogs(commitIndex int) {
	startTimeNow := time.Now()
	defer func() { cm.latency.processLogs.observe(time.Since(startTimeNow)) }()
	cm.mu.Lock()
	commitIndex = min(commitIndex, cm.cmState.commitIndex)
	if commitIndex <= cm.cmState.lastApplied {
		cm.mu.Unlock()
		return
	}
	lastApplied := cm.cmState.lastApplied
	cm.cmState.lastApplied = commitIndex
	cm.persistToStorageLocked(persistSourceApply)
	cm.mu.Unlock()

	start := lastApplied + 1
	for start <= commitIndex {
		end := start + _maxApplyBatchSize - 1
		if end > commitIndex {
			end = commitIndex
		}
		cm.sendBatch(start, end)
		start = end + 1
	}
}

// runFSM последовательно обрабатывает записи журнала, создаёт снимки
// и восстанавливает состояние по снимку. Для BatchingFSM команды
// применяются группами через ApplyBatch, иначе — по одной через Apply.
//
// После обработки группы runFSM вызывает publishFsmApplied. При успешном
// восстановлении fsmAppliedIndex получает индекс снимка. Записи, уже
// вошедшие в снимок, исключаются из последующих групп.
func (cm *ConsensusModule) runFSM() {
	batchingFSM, supportsBatch := cm.fsm.(BatchingFSM)
	barrierIndex := -1
	for {
		select {
		case batch := <-cm.fsmMutateCh:
			batch = filterSnapshotBatch(batch, barrierIndex)
			// Замер охватывает только применение батча к FSM:
			// прежний defer на выходе измерял время жизни горутины.
			// Наблюдение — атомарная операция, мьютексов не захватывает.
			start := time.Now()
			if supportsBatch {
				cm.applyBatch(batchingFSM, batch)
			} else {
				cm.applySingle(batch)
			}
			cm.latency.fsmApply.observe(time.Since(start))
			cm.publishFsmApplied(batch)
		case req := <-cm.fsmRestoreCh:
			if cm.handleFsmRestore(req) {
				barrierIndex = req.meta.Index
			}
		case req := <-cm.fsmSnapshotCh:
			cm.handleFsmSnapshot(req)
		case <-cm.shutdownCh:
			return
		}
	}
}

// publishFsmApplied обновляет fsmAppliedIndex по последней записи группы.
// Индекс не уменьшается, даже если группа отстаёт от установленного снимка.
// Обновление выполняется после возврата из applyBatch или applySingle,
// в том числе при ErrBatchFSMResponseMismatch, поскольку команды
// уже переданы машине состояний.
func (cm *ConsensusModule) publishFsmApplied(batch []*commitTuple) {
	if len(batch) == 0 {
		return
	}
	batchMax := batch[len(batch)-1].log.Index
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if batchMax > cm.cmState.fsmAppliedIndex {
		cm.cmState.fsmAppliedIndex = batchMax
	}
}

// sendBatch собирает записи с индексами от start до end включительно
// в порядке возрастания. Под блокировкой cm.mu копирует записи журнала
// и извлекает связанные с ними объекты logFuture из inflight.
// Перед отправкой непустой группы в fsmMutateCh освобождает cm.mu.
func (cm *ConsensusModule) sendBatch(start, end int) {
	startTimeNow := time.Now()
	defer func() { cm.latency.sendBatch.observe(time.Since(startTimeNow)) }()
	cm.mu.Lock()
	batch := make([]*commitTuple, 0, end-start+1)
	for idx := start; idx <= end; idx++ {
		future := cm.leaderState.inflight[idx]
		delete(cm.leaderState.inflight, idx)
		if idx > cm.cmState.lastLogIndex {
			cm.counters.sendBatchEntrySkipped.Add(1)
			failSkippedFuture(future)
			continue
		}
		pos := cm.logPositionLocked(idx)
		if pos >= len(cm.cmState.log) {
			if traceEnabled(_traceLevelKeyEvents) {
				cm.traceLogfLocked(
					"sendBatch: logPositionLocked(%d) returned %d, len(log)=%d",
					idx, pos, len(cm.cmState.log),
				)
			}
			cm.counters.sendBatchEntrySkipped.Add(1)
			failSkippedFuture(future)
			continue
		}
		// Защита от применения чужой записи: для idx ниже первого индекса
		// журнала бинарный поиск возвращает позицию 0, но запись log[0]
		// не соответствует idx и не должна применяться к FSM.
		if cm.cmState.log[pos].Index != idx {
			if traceEnabled(_traceLevelKeyEvents) {
				cm.traceLogfLocked(
					"sendBatch: no log entry at index %d (entry=%d), skipping",
					idx, cm.cmState.log[pos].Index,
				)
			}
			cm.counters.sendBatchEntrySkipped.Add(1)
			failSkippedFuture(future)
			continue
		}
		// Копия значения записи журнала под cm.mu обязательна:
		// после cm.mu.Unlock() элемент батча не должен ссылаться в
		// cm.cmState.log. Единственный in-place писатель существующих слотов —
		// конфликтная перезапись в AppendEntries (raft_cm_rpc.go:149); без
		// копии горутина runFSM читала бы запись, которую может перезаписать
		// следующий AppendEntries, пока батч ждёт в fsmMutateCh.
		entry := cm.cmState.log[pos]
		batch = append(batch, &commitTuple{log: &entry, future: future})
	}
	cm.mu.Unlock()
	if len(batch) > 0 {
		// Отправка с веткой shutdownCh: после выхода
		// runFSM по shutdownCh канал fsmMutateCh не дренируется, и при
		// заполненном буфере (1024) простая отправка блокировалась бы
		// навсегда — wg.Wait() в Stop() не завершился бы.
		select {
		case cm.fsmMutateCh <- batch:
		case <-cm.shutdownCh:
			for _, ct := range batch {
				if ct.future != nil {
					ct.future.respond(contract.ErrRaftShutdown)
				}
			}
			return
		}
	}
}
