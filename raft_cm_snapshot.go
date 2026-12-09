package raft

import (
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// SetSnapshotConfig обновляет параметры снимков и сигнализирует
// runSnapshots о необходимости проверить, нужно ли создать снимок.
func (cm *ConsensusModule) SetSnapshotConfig(threshold, trailing int, interval time.Duration) {
	cm.mu.Lock()
	cm.snapshotThreshold = threshold
	cm.snapshotInterval = interval
	cm.trailingLogs = trailing
	cm.mu.Unlock()

	select {
	case cm.snapshotCh <- struct{}{}:
	default:
	}
}

// handleFsmSnapshot обрабатывает запрос на создание снимка от runFSM.
// Вызывается из горутины runFSM при получении reqSnapshotFuture.
// Захватывает фактически применённый индекс и терм, вызывает fsm.Snapshot().
//
// Источник индекса — cmState.fsmAppliedIndex, а не cmState.lastApplied:
// lastApplied означает «диапазон отправлен в очередь машины состояний»
// и продвигается в processLogs до отправки батча, поэтому снимок,
// созданный по нему, мог не содержать результата применения записи с
// этим индексом. fsmAppliedIndex публикует та же горутина runFSM после
// возврата из вызова машины состояний, поэтому опережение невозможно
// по построению, независимо от планировщика.
func (cm *ConsensusModule) handleFsmSnapshot(req *reqSnapshotFuture) {
	startTimeNow := time.Now()
	defer func() { cm.latency.handleFsmSnapshot.observe(time.Since(startTimeNow)) }()

	// Захватываем индекс и терм под cm.mu: cm.cmState.fsmAppliedIndex и
	// cm.cmState.log изменяется из других горутин; чтение без блокировки
	// нарушило бы синхронизацию.
	// fsm.Snapshot() вызываем после снятия блокировки — это дорогая операция.
	cm.mu.Lock()
	if cm.cmState.fsmAppliedIndex < 0 {
		cm.mu.Unlock()
		req.respond(ErrNothingNewToSnapshot)
		return
	}
	// Снимок с индексом, не превышающим lastSnapshotIndex, не добавляет
	// информации: compactLogsLocked с тем же аргументом ничего не сжимает,
	// а повторение цикла «создать снимок → сжатие вхолостую» только
	// нагружает хранилище. Защищает и монотонность lastSnapshotIndex.
	if cm.cmState.fsmAppliedIndex <= cm.cmState.lastSnapshotIndex {
		cm.mu.Unlock()
		req.respond(ErrNothingNewToSnapshot)
		return
	}
	index := cm.cmState.fsmAppliedIndex
	term := cm.lookupTermLocked(index)
	configuration, configIndex, configErr := cm.configurationAtIndexLocked(index)
	if configErr != nil {
		cm.mu.Unlock()
		req.respond(configErr)
		return
	}
	if cm.cmState.fsmAppliedIndex < cm.cmState.lastApplied {
		// Снимок создаётся внутри окна, в котором машина состояний
		// отстаёт от диспетчеризации. Ранее индекс брался из lastApplied,
		// и снимок фиксировался с завышенным индексом.
		cm.counters.snapshotIndexBehindDispatched.Add(1)
		if traceEnabled(_traceLevelPreVote) {
			cm.traceLogfLocked(
				"handleFsmSnapshot: FSM behind dispatch: fsmAppliedIndex=%d lastApplied=%d lastSnapshotIndex=%d",
				cm.cmState.fsmAppliedIndex, cm.cmState.lastApplied, cm.cmState.lastSnapshotIndex,
			)
		}
	}
	cm.mu.Unlock()

	snap, err := cm.fsm.Snapshot()
	if err != nil {
		req.respond(err)
		return
	}
	req.index = index
	req.term = term
	req.snapshot = snap
	req.configuration = configuration
	req.configIndex = configIndex
	req.respond(nil)
}

// Получает снимок от лидера, сохраняет в SnapshotStore,
// восстанавливает FSM и заменяет журнал.
func (cm *ConsensusModule) handleInstallSnapshot(rpc RPC, req *InstallSnapshotRequest) {
	startTimeNow := time.Now()
	defer func() { cm.latency.installSnapshot.observe(time.Since(startTimeNow)) }()

	resp := &InstallSnapshotResponse{
		RPCHeader: RPCHeader{
			ProtocolVersion: ProtocolVersion,
			ServerID:        cm.id,
		},
		Success: false,
	}
	var rpcErr error
	body := newSnapshotRPCBody(rpc.Reader, req.DataSize, cm.shutdownCh)
	if body != nil {
		rpc.Reader = body
	}
	defer func() { cm.finishInstallSnapshotRPC(rpc, req, resp, rpcErr, body) }()

	cm.mu.Lock()
	proceed := cm.beginInstallSnapshotLocked(req, resp)
	cm.mu.Unlock()
	if !proceed {
		return
	}

	if req.ProtocolVersion != ProtocolVersion {
		rpcErr = ErrUnsupportedProtocol
		return
	}
	if IsNilInterface(cm.snapshotStore) {
		rpcErr = errors.New("snapshot store is unavailable")
		return
	}
	cfg, err := DecodeConfiguration(req.Configuration)
	if err != nil {
		rpcErr = err
		return
	}

	if err := checkConfiguration(cfg); err != nil {
		rpcErr = err
		return
	}
	if req.LastLogIndex < 0 || req.LastLogTerm < 0 || req.LastLogTerm > req.Term ||
		req.ConfigIndex < 0 || req.ConfigIndex > req.LastLogIndex {
		rpcErr = errors.New("invalid InstallSnapshot boundary")
		return
	}

	// Валидация DataSize: защита от паники io.Copy при некорректном размере.
	if req.DataSize <= 0 || req.DataSize > _maxSnapshotDataSize {
		rpcErr = fmt.Errorf("invalid DataSize %d", req.DataSize)
		return
	}

	// Зафиксированная история уже покрывает границу запроса: повторное
	// восстановление могло бы откатить FSM, поэтому оно не требуется.
	cm.mu.Lock()
	stale := req.LastLogIndex <= cm.cmState.commitIndex
	boundaryTerm := cm.lookupTermLocked(req.LastLogIndex)
	if stale {
		cm.counters.installSnapshotSkippedStale = incPeerCountLocked(cm.counters.installSnapshotSkippedStale, req.LeaderID)
	}
	lastSnapshotIndex := cm.cmState.lastSnapshotIndex
	cm.mu.Unlock()
	if stale {
		if boundaryTerm >= 0 && boundaryTerm != req.LastLogTerm {
			rpcErr = errors.New("snapshot conflicts with committed boundary")
			return
		}
		if traceEnabled(_traceLevelPreVote) {
			cm.traceLogf(
				"InstallSnapshot skipped as no-op: LastLogIndex=%d <= lastSnapshotIndex=%d (leaderID=%d)",
				req.LastLogIndex, lastSnapshotIndex, req.LeaderID,
			)
		}
		resp.Success = true
		return
	}

	sink, err := cm.receiveSnapshot(rpc, req, cfg)
	if err != nil {
		rpcErr = err
		return
	}

	result := cm.publishInstalledSnapshot(sink, req, cfg)
	resp.Term, resp.Success, rpcErr = result.term, result.success, result.err
	if resp.Success {
		cm.counters.installSnapshotReceived.Add(1)
	}
}

// beginInstallSnapshotLocked снимает терм для ответа, отклоняет запрос
// с устаревшим термом и обновляет отметки контакта с лидером. Возвращает
// false, если снимок принимать не нужно.
// Требует удержания cm.mu.
func (cm *ConsensusModule) beginInstallSnapshotLocked(
	req *InstallSnapshotRequest, resp *InstallSnapshotResponse,
) (proceed bool) {
	// Term снимается под cm.mu: чтение cm.cmState.currentTerm
	// вне критической секции — data race.
	resp.Term = cm.cmState.currentTerm
	if cm.cmState.state == Dead {
		return false
	}
	if req.Term < cm.cmState.currentTerm {
		return false
	}
	if req.Term > cm.cmState.currentTerm {
		cm.becomeFollowerLocked(req.Term)
		resp.Term = req.Term
	}
	cm.cmState.electionResetEvent = time.Now()
	cm.cmState.leaderLastContact = time.Now()
	cm.cmState.leaderID = req.LeaderID
	return true
}

// installSnapshotStateLocked заменяет состояние узла метаданными
// принятого снимка: водяные знаки журнала и снимка, отметки применения
// и фиксации, уплотнение журнала и запись постоянного состояния.
// Требует удержания cm.mu.
func (cm *ConsensusModule) installSnapshotStateLocked(meta *SnapshotMeta) error {
	var suffix []LogEntry
	pos := cm.logPositionLocked(meta.Index)
	if pos < len(cm.cmState.log) && cm.cmState.log[pos].Index == meta.Index && cm.cmState.log[pos].Term == meta.Term {
		suffix = append([]LogEntry(nil), cm.cmState.log[pos+1:]...)
	}
	cfg, err := snapshotConfigurations(meta, suffix)
	if err != nil {
		return err
	}
	for i, entry := range suffix {
		if entry.Index != meta.Index+1+i || entry.Term < meta.Term {
			cm.counters.snapshotLogBoundaryViolation.Add(1)
			err := errors.New("snapshot log suffix is inconsistent")
			if traceEnabled(_traceLevelKeyEvents) {
				cm.traceLogfLocked(
					"handleInstallSnapshot: snapshot/log boundary violation: %v (lastLogIndex=%d, lastSnapshotIndex=%d)",
					err, cm.cmState.lastLogIndex, cm.cmState.lastSnapshotIndex,
				)
			}
			return err
		}
	}
	cm.cmState.log = suffix
	cm.cmState.lastSnapshotIndex, cm.cmState.lastSnapshotTerm = meta.Index, meta.Term
	copied := copySnapshotMeta(meta)
	cm.cmState.snapshotMeta = &copied
	cm.cmState.configurations = cfg
	cm.cmState.commitIndex = max(cm.cmState.commitIndex, meta.Index)
	cm.cmState.lastApplied = max(cm.cmState.lastApplied, meta.Index)
	cm.rebuildLastLogLocked()
	cm.rebuildTermIndexMapLocked()
	cm.markLogRewriteDirtyLocked()
	cm.dirty.mark(dirtyCauseInstallSnapshot, 0)
	cm.persistToStorageLocked(persistSourceInstallSnapshot)
	return nil
}

// receiveSnapshot пишет тело во временный sink без блокировки снимков.
// Владение готовым временным объектом получает публикующая функция.
func (cm *ConsensusModule) receiveSnapshot(
	rpc RPC, req *InstallSnapshotRequest, cfg Configuration,
) (SnapshotSink, error) {
	sink, err := cm.snapshotStore.Create(req.LastLogIndex, req.LastLogTerm, req.ConfigIndex, cfg)
	if err != nil {
		return nil, err
	}
	if sink == nil {
		return nil, errors.New("snapshotStore.Create returned nil sink without error")
	}
	if rpc.Reader == nil {
		return nil, errors.Join(errors.New("InstallSnapshot with nil Reader"), sink.Cancel())
	}
	n, err := io.Copy(sink, rpc.Reader)
	if err == nil && n != req.DataSize {
		err = fmt.Errorf("snapshot size mismatch: got %d, expected %d", n, req.DataSize)
	}
	if err != nil {
		return nil, errors.Join(err, sink.Cancel())
	}
	if sink.ID() == "" {
		return nil, errors.Join(errors.New("sink.ID() is empty"), sink.Cancel())
	}
	return sink, nil
}

// runSnapshots — фоновая горутина управления снимками.
// Запускается только если cm.snapshotStore != nil.
// Проверяет необходимость снимка по таймеру или при сигнале из snapshotCh.
// Завершается при закрытии shutdownCh.
func (cm *ConsensusModule) runSnapshots() {
	for {
		cm.mu.Lock()
		interval := cm.snapshotInterval
		cm.mu.Unlock()

		select {
		case <-cm.snapshotCh:
			if cm.shouldSnapshot() {
				if err := cm.takeSnapshot(); err != nil {
					// Ошибки создания снимка не должны быть тихими
					// ретрай обеспечивает следующий цикл.
					if traceEnabled(_traceLevelKeyEvents) {
						cm.traceLogf("runSnapshots: takeSnapshot failed: %v", err)
					}
				}
			}
		case <-time.After(interval):
			if cm.shouldSnapshot() {
				if err := cm.takeSnapshot(); err != nil {
					if traceEnabled(_traceLevelKeyEvents) {
						cm.traceLogf("runSnapshots: takeSnapshot failed: %v", err)
					}
				}
			}
		case <-cm.shutdownCh:
			return
		}
	}
}

// takeSnapshot создаёт снимок и сжимает журнал.
// Вызывается только из runSnapshots.
func (cm *ConsensusModule) takeSnapshot() error {
	startTimeNow := time.Now()
	defer func() { cm.latency.takeSnapshot.observe(time.Since(startTimeNow)) }()
	snapReq := &reqSnapshotFuture{}
	snapReq.init(cm.shutdownCh)

	select {
	case cm.fsmSnapshotCh <- snapReq:
	case <-cm.shutdownCh:
		return contract.ErrRaftShutdown
	case <-time.After(_defaultTakeSnapshotTimeout):
		cm.mu.Lock()
		applied := cm.cmState.fsmAppliedIndex
		dispatched := cm.cmState.lastApplied
		lastSnapshotIndex := cm.cmState.lastSnapshotIndex
		cm.mu.Unlock()
		return fmt.Errorf(
			"takeSnapshot: timeout sending to fsmSnapshotCh "+
				"(fsmAppliedIndex=%d, lastApplied=%d, lastSnapshotIndex=%d, pending batches=%d)",
			applied, dispatched, lastSnapshotIndex, len(cm.fsmMutateCh),
		)
	}

	if err := snapReq.Error(); err != nil {
		if err == ErrNothingNewToSnapshot {
			return nil
		}
		return err
	}
	if snapReq.snapshot == nil {
		return errors.New("takeSnapshot: snapshot is nil after successful FSM response")
	}
	defer snapReq.snapshot.Release()

	sink, err := cm.snapshotStore.Create(snapReq.index, snapReq.term, snapReq.configIndex, snapReq.configuration)
	if err != nil {
		return fmt.Errorf("failed to create snapshot: %w", err)
	}
	if sink == nil {
		return errors.New("snapshotStore.Create returned nil sink without error")
	}

	staging := &stagingSnapshotSink{SnapshotSink: sink}
	if err := snapReq.snapshot.Persist(staging); err != nil {
		return fmt.Errorf("persist snapshot: %w", errors.Join(err, staging.Cancel()))
	}
	if err := staging.complete(); err != nil {
		return errors.Join(err, staging.Cancel())
	}
	return cm.publishLocalSnapshot(sink, snapReq)
}

// shouldSnapshot проверяет, нужно ли создать снимок.
// Снимок нужен, если с момента последнего снимка накопилось
// больше snapshotThreshold записей.
func (cm *ConsensusModule) shouldSnapshot() bool {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.cmState.lastLogIndex < 0 {
		return false
	}
	if cm.snapshotStore == nil {
		return false
	}
	delta := cm.cmState.lastLogIndex - cm.cmState.lastSnapshotIndex
	return delta >= cm.snapshotThreshold
}
