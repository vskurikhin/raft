package raft

import (
	"errors"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// snapshotInstallDecision повторно проверяет запрос перед публикацией.
func (cm *ConsensusModule) snapshotInstallDecision(term, index, boundaryTerm int) (bool, fsmRestoreResult) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	result := fsmRestoreResult{term: cm.cmState.currentTerm}
	if cm.cmState.state == Dead || cm.shutdownClosed {
		result.err = contract.ErrRaftShutdown
		return false, result
	}
	if term != cm.cmState.currentTerm {
		return false, result
	}
	if index <= cm.cmState.commitIndex {
		storedTerm := cm.lookupTermLocked(index)
		if storedTerm >= 0 && storedTerm != boundaryTerm {
			result.err = errors.New("snapshot conflicts with committed boundary")
		} else {
			result.success = true
		}
		return false, result
	}
	return true, result
}

// publishInstalledSnapshot удерживает snapshotMu во время публикации
// принятого снимка, ожидания результата восстановления и очистки
// хранилища. При остановке узла ожидание может завершиться, пока
// Restore ещё выполняется. Данные RPC прочитаны до взятия блокировки.
func (cm *ConsensusModule) publishInstalledSnapshot(
	sink SnapshotSink, req *InstallSnapshotRequest, cfg Configuration,
) fsmRestoreResult {
	cm.snapshotMu.Lock()
	defer cm.snapshotMu.Unlock()
	proceed, result := cm.snapshotInstallDecision(req.Term, req.LastLogIndex, req.LastLogTerm)
	if !proceed {
		result.err = errors.Join(result.err, sink.Cancel())
		if result.err != nil {
			result.success = false
		}
		return result
	}
	if err := sink.Close(); err != nil {
		return fsmRestoreResult{err: errors.Join(err, sink.Cancel())}
	}
	meta, reader, err := cm.snapshotStore.Open(sink.ID())
	if err != nil {
		return fsmRestoreResult{err: err}
	}
	expected := &SnapshotMeta{
		Version: ProtocolVersion, ID: sink.ID(), Index: req.LastLogIndex, Term: req.LastLogTerm,
		ConfigIndex: req.ConfigIndex, Configuration: cfg,
	}
	if err := validateSnapshotReference(expected, meta); err != nil {
		return fsmRestoreResult{err: errors.Join(err, reader.Close())}
	}
	if meta.Size != req.DataSize {
		return fsmRestoreResult{err: errors.Join(errors.New("snapshot size differs from request"), reader.Close())}
	}
	result = cm.requestFsmRestore(meta, reader, req.Term)
	if result.err == nil && result.success {
		result.err = cm.reapActiveSnapshot()
		if result.err != nil {
			result.success = false
		}
	}
	return result
}

func (cm *ConsensusModule) canPublishSnapshot(index int) (bool, error) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.cmState.state == Dead || cm.shutdownClosed {
		return false, contract.ErrRaftShutdown
	}
	return index > cm.cmState.lastSnapshotIndex, nil
}

// publishLocalSnapshot под защитой snapshotMu завершает запись снимка,
// обновляет его метаданные и сохраняет состояние узла после сжатия
// журнала с учётом trailingLogs. Если хранилище поддерживает очистку,
// узел запрашивает удаление устаревших снимков до снятия блокировки.
func (cm *ConsensusModule) publishLocalSnapshot(sink SnapshotSink, req *reqSnapshotFuture) error {
	cm.snapshotMu.Lock()
	defer cm.snapshotMu.Unlock()
	current, err := cm.canPublishSnapshot(req.index)
	if !current || err != nil {
		return errors.Join(err, sink.Cancel())
	}
	if err := sink.Close(); err != nil {
		return errors.Join(err, sink.Cancel())
	}
	if err := cm.commitLocalSnapshot(sink.ID(), req); err != nil {
		return err
	}
	return cm.reapActiveSnapshot()
}

func (cm *ConsensusModule) commitLocalSnapshot(id string, req *reqSnapshotFuture) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.cmState.state == Dead || cm.shutdownClosed {
		return contract.ErrRaftShutdown
	}
	if req.index <= cm.cmState.lastSnapshotIndex {
		return nil
	}
	cm.cmState.snapshotMeta = &SnapshotMeta{
		Version: ProtocolVersion, ID: id, Index: req.index, Term: req.term,
		ConfigIndex: req.configIndex, Configuration: copySnapshotConfiguration(req.configuration),
	}
	cm.cmState.lastSnapshotIndex, cm.cmState.lastSnapshotTerm = req.index, req.term
	cm.compactLogsLocked(req.index - cm.trailingLogs)
	// Новая ссылка требует полного пакета и при сохранении всего служебного хвоста.
	cm.markLogRewriteDirtyLocked()
	cm.persistToStorageLocked(persistSourceTakeSnapshot)
	return nil
}
