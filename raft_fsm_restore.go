package raft

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"sync"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// restoreReader позволяет машине состояний и узлу вызвать Close
// для одного потока. Поток закрывается один раз, и оба вызова
// возвращают один и тот же результат. После закрытия Read возвращает
// fs.ErrClosed. Одновременно читать и закрывать поток нельзя.
type restoreReader struct {
	reader io.ReadCloser
	once   sync.Once
	closed bool
	err    error
}

func (r *restoreReader) Read(p []byte) (int, error) {
	if r.closed {
		return 0, fs.ErrClosed
	}
	return r.reader.Read(p)
}

func (r *restoreReader) Close() error {
	r.once.Do(func() { r.closed = true; r.err = r.reader.Close() })
	return r.err
}

func restoreFSM(fsm FSM, reader *restoreReader) error {
	restoreErr := fsm.Restore(reader)
	return errors.Join(restoreErr, reader.Close())
}

type fsmRestoreRequest struct {
	meta   SnapshotMeta
	reader *restoreReader
	term   int
	result chan fsmRestoreResult
}

type fsmRestoreResult struct {
	term    int
	success bool
	err     error
}

// requestFsmRestore передаёт запрос и поток в runFSM через канал
// без буфера. При остановке узла до передачи отправитель сам закрывает
// поток. После передачи он лишь прекращает ждать ответа, а поток
// остаётся в распоряжении runFSM.
func (cm *ConsensusModule) requestFsmRestore(meta *SnapshotMeta, reader io.ReadCloser, term int) fsmRestoreResult {
	wrapped := &restoreReader{reader: reader}
	req := &fsmRestoreRequest{reader: wrapped, term: term, result: make(chan fsmRestoreResult, 1)}
	if meta == nil {
		return fsmRestoreResult{err: errors.Join(errors.New("snapshot metadata is nil"), wrapped.Close())}
	}
	req.meta = copySnapshotMeta(meta)
	select {
	case <-cm.shutdownCh:
		return fsmRestoreResult{err: errors.Join(contract.ErrRaftShutdown, wrapped.Close())}
	default:
	}
	select {
	case cm.fsmRestoreCh <- req:
	case <-cm.shutdownCh:
		return fsmRestoreResult{err: errors.Join(contract.ErrRaftShutdown, wrapped.Close())}
	}
	select {
	case result := <-req.result:
		return result
	case <-cm.shutdownCh:
		return fsmRestoreResult{err: contract.ErrRaftShutdown}
	}
}

// handleFsmRestore возвращает true, если машина состояний восстановлена
// из снимка. Тогда runFSM исключает из следующих групп записи, вошедшие
// в снимок, даже если за время восстановления сменился терм и подтвердить
// успех RPC уже нельзя.
func (cm *ConsensusModule) handleFsmRestore(req *fsmRestoreRequest) bool {
	restore, result := cm.prepareFsmRestore(req)
	if !restore {
		closeErr := req.reader.Close()
		if closeErr != nil && result.err == nil && !result.success {
			result.err = ErrLeadershipLost
		}
		result.err = errors.Join(result.err, closeErr)
		if result.err != nil {
			result.success = false
		}
		req.result <- result
		return false
	}
	if err := restoreFSM(cm.fsm, req.reader); err != nil {
		log.Fatalf("raft: installed snapshot restore failed: %v", err)
	}
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.cmState.fsmAppliedIndex = req.meta.Index
	result.term = cm.cmState.currentTerm
	result.success = cm.cmState.state != Dead && result.term == req.term
	if cm.cmState.state == Dead {
		result.err = contract.ErrRaftShutdown
	}
	select {
	case cm.commitCh <- cm.cmState.commitIndex:
	default:
	}
	req.result <- result
	return true
}

func (cm *ConsensusModule) prepareFsmRestore(req *fsmRestoreRequest) (bool, fsmRestoreResult) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	result := fsmRestoreResult{term: cm.cmState.currentTerm}
	if cm.cmState.state == Dead || cm.shutdownClosed {
		result.err = contract.ErrRaftShutdown
		return false, result
	}
	select {
	case <-cm.shutdownCh:
		result.err = contract.ErrRaftShutdown
		return false, result
	default:
	}
	if req.term != cm.cmState.currentTerm {
		return false, result
	}
	if err := validateInstallMeta(&req.meta, req.term); err != nil {
		result.err = err
		return false, result
	}
	if req.meta.Index <= cm.cmState.commitIndex {
		term := cm.lookupTermLocked(req.meta.Index)
		if term >= 0 && term != req.meta.Term {
			result.err = errors.New("snapshot conflicts with committed boundary")
			return false, result
		}
		result.success = true
		return false, result
	}
	if err := cm.installSnapshotStateLocked(&req.meta); err != nil {
		result.err = err
		return false, result
	}
	return true, result
}

func validateInstallMeta(meta *SnapshotMeta, currentTerm int) error {
	if meta.Version != ProtocolVersion || meta.ID == "" || meta.Index < 0 || meta.Term < 0 ||
		meta.Term > currentTerm || meta.ConfigIndex < 0 || meta.ConfigIndex > meta.Index {
		return fmt.Errorf("invalid snapshot metadata: index=%d term=%d configIndex=%d", meta.Index, meta.Term, meta.ConfigIndex)
	}
	return checkConfiguration(meta.Configuration)
}

// filterSnapshotBatch исключает записи с индексом не выше barrierIndex.
// Результаты этих команд по снимку определить нельзя, поэтому ожидающие
// их запросы завершаются с ошибкой ErrLeadershipLost.
func filterSnapshotBatch(batch []*commitTuple, barrierIndex int) []*commitTuple {
	kept := batch[:0]
	for _, ct := range batch {
		if ct.log.Index <= barrierIndex {
			failSkippedFuture(ct.future)
			continue
		}
		kept = append(kept, ct)
	}
	clear(batch[len(kept):])
	return kept
}

func failSkippedFuture(future *logFuture) {
	if future != nil {
		future.respond(ErrLeadershipLost)
	}
}
