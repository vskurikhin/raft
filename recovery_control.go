package raft

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync/atomic"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

const (
	recoveryStatusOp  = "status"
	recoveryVerifyOp  = "verify"
	recoveryAddOp     = "add-nonvoter"
	recoveryRemoveOp  = "remove"
	recoveryPromoteOp = "promote"
	recoverySealOp    = "seal-source"
	recoverySuccess   = "success"
	recoveryError     = "error"
	recoveryUnknown   = "unknown"
)

// RecoveryRequest описывает одну операцию обслуживания, выполняемую
// узлом. Timeout ограничивает ожидание результата, но не отменяет
// принятую запись журнала.
type RecoveryRequest struct {
	Operation           string
	RequestID           string
	ExpectedTerm        *int
	ExpectedConfigIndex *int
	ServerID            *int
	Address             string
	Timeout             time.Duration
}

// RecoveryStatus содержит независимые копии состояния узла, метаданных
// снимка, границ подтверждения соседей и обоих составов кластера.
//
//nolint:tagliatelle // Локальный протокол использует согласованные имена lowerCamelCase.
type RecoveryStatus struct {
	ServerID       int           `json:"serverID"`
	Term           int           `json:"term"`
	Role           string        `json:"role"`
	Committed      Configuration `json:"committed"`
	CommittedIndex int           `json:"committedIndex"`
	Latest         Configuration `json:"latest"`
	LatestIndex    int           `json:"latestIndex"`
	CommitIndex    int           `json:"commitIndex"`
	AppliedIndex   int           `json:"appliedIndex"`
	Snapshot       *SnapshotMeta `json:"snapshot"`
	SnapshotIndex  int           `json:"snapshotIndex"`
	SnapshotTerm   int           `json:"snapshotTerm"`
	MatchIndex     map[int]int   `json:"matchIndex"`
}

// RecoveryResult различает подтверждённый исход (success, error)
// и неизвестный исход (unknown).
//
//nolint:tagliatelle // Локальный протокол использует согласованные имена lowerCamelCase.
type RecoveryResult struct {
	RequestID    string         `json:"requestID"`
	Outcome      string         `json:"outcome"`
	Error        string         `json:"error,omitempty"`
	Index        *int           `json:"index,omitempty"`
	Status       RecoveryStatus `json:"status"`
	ManifestPath string         `json:"manifestPath,omitempty"`
	ManifestHash string         `json:"manifestHash,omitempty"`
}

// Validate проверяет поля операции независимо от состояния узла.
//
//nolint:gocritic // Контракт принимает независимое значение запроса.
func (r RecoveryRequest) Validate() error {
	if r.RequestID == "" || len(r.RequestID) > 128 {
		return errors.New("requestID must contain 1..128 bytes")
	}
	if r.Timeout < time.Millisecond || r.Timeout > 5*time.Minute {
		return errors.New("timeout must be 1..300000 milliseconds")
	}
	switch r.Operation {
	case recoveryStatusOp, recoveryVerifyOp:
		if r.ExpectedTerm != nil || r.ExpectedConfigIndex != nil || r.ServerID != nil || r.Address != "" {
			return errors.New("unexpected operation fields")
		}
	case recoveryAddOp, recoveryRemoveOp, recoveryPromoteOp, recoverySealOp:
		if r.ExpectedTerm == nil || *r.ExpectedTerm < 0 ||
			r.ExpectedConfigIndex == nil || *r.ExpectedConfigIndex < 0 ||
			r.ServerID == nil || *r.ServerID < 0 {
			return errors.New("expectedTerm, expectedConfigIndex and serverID must be non-negative integers")
		}
		addressRequired := r.Operation == recoveryAddOp || r.Operation == recoveryPromoteOp
		if addressRequired != (r.Address != "") {
			return errors.New("invalid address for operation")
		}
	default:
		return fmt.Errorf("unknown operation %q", r.Operation)
	}
	return nil
}

func (cm *ConsensusModule) recoveryStatus() RecoveryStatus {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	return cm.recoveryStatusLocked()
}

func (cm *ConsensusModule) recoveryStatusContext(ctx context.Context) (RecoveryStatus, error) {
	for !cm.mu.TryLock() {
		select {
		case <-ctx.Done():
			return RecoveryStatus{}, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	defer cm.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return RecoveryStatus{}, err
	}
	return cm.recoveryStatusLocked(), nil
}

// recoveryStatusLocked копирует сведения о состоянии узла для отчёта.
// Требует удержания cm.mu.
func (cm *ConsensusModule) recoveryStatusLocked() RecoveryStatus {
	s := RecoveryStatus{
		ServerID:       cm.id,
		Term:           cm.cmState.currentTerm,
		Role:           cm.cmState.state.String(),
		Committed:      copySnapshotConfiguration(cm.cmState.configurations.committed),
		CommittedIndex: cm.cmState.configurations.committedIndex,
		Latest:         copySnapshotConfiguration(cm.cmState.configurations.latest),
		LatestIndex:    cm.cmState.configurations.latestIndex,
		CommitIndex:    cm.cmState.commitIndex,
		AppliedIndex:   cm.cmState.fsmAppliedIndex,
		SnapshotIndex:  cm.cmState.lastSnapshotIndex,
		SnapshotTerm:   cm.cmState.lastSnapshotTerm,
		MatchIndex:     maps.Clone(cm.leaderState.matchIndex),
	}
	if cm.cmState.snapshotMeta != nil {
		meta := copySnapshotMeta(cm.cmState.snapshotMeta)
		s.Snapshot = &meta
	}
	return s
}

// Запрос в очереди хранит контекст для проверки времени ожидания перед допуском в цикле лидера.
//
//nolint:containedctx
type recoveryAdmission struct {
	ctx               context.Context
	term, configIndex int
	state             atomic.Uint32
}

const (
	recoveryWaiting uint32 = iota
	recoveryAccepted
	recoveryCancelled
)

func (a *recoveryAdmission) cancelBeforeAcceptance() bool {
	return a.state.CompareAndSwap(recoveryWaiting, recoveryCancelled)
}

// checkRecoveryAdmissionLocked проверяет, что запрос ещё действителен,
// узел остаётся лидером, а терм и конфигурация соответствуют ожидаемым.
// Запрос на удаление самого лидера отклоняется.
// Требует удержания cm.mu.
func (cm *ConsensusModule) checkRecoveryAdmissionLocked(a *recoveryAdmission, id int, remove bool) error {
	if err := a.ctx.Err(); err != nil {
		return err
	}
	if cm.cmState.state != Leader || cm.cmState.currentTerm != a.term {
		return ErrNotLeader
	}
	c := cm.cmState.configurations
	if c.committedIndex != a.configIndex || c.latestIndex != c.committedIndex {
		return errors.New("recovery configuration is stale or pending")
	}
	if remove && id == cm.id {
		return errors.New("recovery self-removal is forbidden")
	}
	return nil
}

// Значение запроса не изменяется в течение операции.
//
//nolint:gocritic
func (cm *ConsensusModule) recoveryChange(ctx context.Context, r RecoveryRequest) (IndexFuture, *recoveryAdmission) {
	command := AddNonvoter
	switch r.Operation {
	case recoveryRemoveOp:
		command = RemoveServer
	case recoveryPromoteOp:
		command = AddVoter
	}
	a := &recoveryAdmission{ctx: ctx, term: *r.ExpectedTerm, configIndex: *r.ExpectedConfigIndex}
	f := &configurationChangeFuture{
		req: configurationChangeRequest{
			command: command, serverID: ServerID(*r.ServerID), serverAddress: ServerAddress(r.Address),
		},
		recovery: a,
	}
	f.init(cm.shutdownCh)
	if err := cm.enqueueConfigurationChange(f); err != nil {
		return errorFuture{err: err}, a
	}
	return f, a
}

// RecoveryControl выполняет одну операцию обслуживания на локальном узле.
// Операция seal-source останавливает сервер перед чтением файлов
// и созданием манифеста. Если исход операции неизвестен (unknown),
// перед повтором нужно запросить состояние узла (status) и проверить
// лидерство (verify).
//
// Публичный контракт принимает значение запроса.
//
//nolint:gocritic
func (s *Server) RecoveryControl(ctx context.Context, r RecoveryRequest) (RecoveryResult, error) {
	result := RecoveryResult{RequestID: r.RequestID, Outcome: recoveryError}
	if err := r.Validate(); err != nil {
		result.Error = err.Error()
		return result, err
	}
	if !s.recoveryBusy.CompareAndSwap(false, true) {
		err := errors.New("recovery operation already in progress")
		result.Error = err.Error()
		return result, err
	}
	defer s.recoveryBusy.Store(false)
	ctx, cancel := context.WithTimeout(ctx, r.Timeout)
	defer cancel()
	status, statusErr := s.cm.recoveryStatusContext(ctx)
	if statusErr != nil {
		result.Error = statusErr.Error()
		return result, statusErr
	}
	result.Status = status
	var err error
	switch r.Operation {
	case recoveryStatusOp:
		err = ctx.Err()
	case recoveryVerifyOp:
		err = waitRecoveryFuture(ctx, s.cm.verifyLeader(ctx), s.cm.shutdownCh)
	case recoverySealOp:
		result.ManifestPath, result.ManifestHash, err = s.sealRecoverySource(ctx, r)
		if err != nil && s.cm.shutdownClosedForRecovery() {
			result.Outcome = recoveryUnknown
		}
	default:
		future, admission := s.cm.recoveryChange(ctx, r)
		err = waitRecoveryFuture(ctx, future, s.cm.shutdownCh)
		if err == nil {
			index := future.Index()
			result.Index = &index
		} else {
			if !admission.cancelBeforeAcceptance() && admission.state.Load() == recoveryAccepted {
				result.Outcome = recoveryUnknown
			}
		}
	}
	if r.Operation == recoverySealOp && s.cm.shutdownClosedForRecovery() {
		result.Status = s.cm.recoveryStatus()
	} else if status, statusErr := s.cm.recoveryStatusContext(ctx); statusErr == nil {
		result.Status = status
	} else if err == nil {
		err = statusErr
		if r.Operation != recoveryStatusOp && r.Operation != recoveryVerifyOp {
			result.Outcome = recoveryUnknown
		}
	}
	if err != nil {
		result.Error = err.Error()
	} else {
		result.Outcome = recoverySuccess
	}
	return result, err
}

func waitRecoveryFuture(ctx context.Context, f Future, shutdown <-chan struct{}) error {
	select {
	case err := <-f.ErrorCh():
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-shutdown:
		return errors.New("raft is shut down")
	}
}

func (cm *ConsensusModule) shutdownClosedForRecovery() bool {
	select {
	case <-cm.shutdownCh:
		return true
	default:
		return false
	}
}

func (cm *ConsensusModule) enqueueRecoveryConfiguration(f *configurationChangeFuture) error {
	a := f.recovery
	for !cm.mu.TryLock() {
		select {
		case <-a.ctx.Done():
			return a.ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	err := cm.checkRecoveryAdmissionLocked(a, int(f.req.serverID), f.req.command == RemoveServer)
	if err == nil && atomic.LoadInt32(&cm.leaderState.leadershipTransferInProgress) != 0 {
		err = ErrLeadershipTransferInProgress
	}
	cm.mu.Unlock()
	if err != nil {
		return err
	}
	select {
	case cm.confChangeCh <- f:
		return nil
	case <-a.ctx.Done():
		return a.ctx.Err()
	case <-cm.shutdownCh:
		return errors.New("raft is shut down")
	}
}

func (cm *ConsensusModule) verifyLeader(ctx context.Context) Future {
	if ctx.Done() == nil {
		cm.mu.Lock()
	} else {
		for !cm.mu.TryLock() {
			select {
			case <-ctx.Done():
				return errorFuture{err: ctx.Err()}
			case <-time.After(time.Millisecond):
			}
		}
	}
	isLeader := cm.cmState.state == Leader
	cm.mu.Unlock()
	if !isLeader {
		return errorFuture{err: ErrNotLeader}
	}
	vf := &verifyFuture{
		voted: make(map[int]struct{}),
	}
	vf.init(cm.shutdownCh)
	select {
	case cm.verifyCh <- vf:
		return vf
	case <-ctx.Done():
		return errorFuture{err: ctx.Err()}
	case <-cm.shutdownCh:
		return errorFuture{err: contract.ErrRaftShutdown}
	}
}
