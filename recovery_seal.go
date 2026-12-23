package raft

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"runtime/debug"
	"slices"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

type recoverySource interface {
	ReadRecoverySet() (contract.RecoverySet, error)
	PublishRecoveryManifest(string, []byte) (string, error)
}

// RecoveryManifest связывает подтверждённое состояние исходного узла
// с проверенным набором его файлов. При замене узла происхождение
// данных проверяют по независимым сведениям оператора. Одних
// контрольных сумм файлов для этого недостаточно.
//
// Manifest сохраняет точные имена полей Go, включая ID и UTC.
//
//nolint:tagliatelle
type RecoveryManifest struct {
	Version         int                  `json:"Version"`
	RequestID       string               `json:"RequestID"`
	SourceID        int                  `json:"SourceID"`
	ReplacementID   int                  `json:"ReplacementID"`
	ProgramRevision string               `json:"ProgramRevision"`
	ProgramModified bool                 `json:"ProgramModified"`
	CreatedUTC      time.Time            `json:"CreatedUTC"`
	Checkpoint      RecoveryStatus       `json:"Checkpoint"`
	Source          contract.RecoverySet `json:"Source"`
	FirstLogIndex   int                  `json:"FirstLogIndex"`
	LastLogIndex    int                  `json:"LastLogIndex"`
}

// Функция принимает значение запроса и не изменяет его.
//
//nolint:gocritic
func (s *Server) sealRecoverySource(ctx context.Context, r RecoveryRequest) (string, string, error) {
	revision, modified := recoveryProgramRevision()
	if s.recoveryRevision != nil {
		revision, modified = s.recoveryRevision()
	}
	if revision == recoveryUnknown {
		return "", "", errors.New("program revision is unavailable; build with VCS metadata")
	}
	source, ok := s.storage.(recoverySource)
	if !ok {
		return "", "", errors.New("storage does not support offline recovery inspection")
	}
	if err := waitRecoveryFuture(ctx, s.cm.verifyLeader(ctx), s.cm.shutdownCh); err != nil {
		return "", "", err
	}
	checkpoint, err := s.cm.recoveryCheckpoint(ctx, r)
	if err != nil {
		return "", "", err
	}
	if err := s.cm.waitRecoveryApplied(ctx, &checkpoint); err != nil {
		return "", "", err
	}
	if err := ctx.Err(); err != nil {
		return "", "", err
	}
	s.Shutdown()
	if err := ctx.Err(); err != nil {
		return "", "", err
	}
	set, err := source.ReadRecoverySet()
	if err != nil {
		return "", "", err
	}
	if err := validateRecoveryCheckpoint(checkpoint, *r.ServerID, set); err != nil {
		return "", "", err
	}
	manifest := RecoveryManifest{
		Version: 1, RequestID: r.RequestID, SourceID: s.serverID, ReplacementID: *r.ServerID,
		ProgramRevision: revision, ProgramModified: modified, CreatedUTC: time.Now().UTC(),
		Checkpoint: checkpoint, Source: set,
	}
	manifest.FirstLogIndex, manifest.LastLogIndex = -1, -1
	if len(set.Entries) > 0 {
		manifest.FirstLogIndex = set.Entries[0].Index
		manifest.LastLogIndex = set.Entries[len(set.Entries)-1].Index
	}
	// Вложенные типы состава и снимка сохраняют действующие имена полей Go.
	//nolint:musttag
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return "", "", err
	}
	if err := ctx.Err(); err != nil {
		return "", "", err
	}
	path, err := source.PublishRecoveryManifest(r.RequestID, data)
	if err != nil {
		return "", "", err
	}
	if err := ctx.Err(); err != nil {
		return "", "", err
	}
	sum := sha256.Sum256(data)
	return path, hex.EncodeToString(sum[:]), nil
}

// Функция принимает значение запроса и не изменяет его.
//
//nolint:gocritic
func (cm *ConsensusModule) recoveryCheckpoint(ctx context.Context, r RecoveryRequest) (RecoveryStatus, error) {
	for !cm.mu.TryLock() {
		select {
		case <-ctx.Done():
			return RecoveryStatus{}, ctx.Err()
		case <-time.After(time.Millisecond):
		}
	}
	defer cm.mu.Unlock()
	a := &recoveryAdmission{ctx: ctx, term: *r.ExpectedTerm, configIndex: *r.ExpectedConfigIndex}
	if err := cm.checkRecoveryAdmissionLocked(a, *r.ServerID, false); err != nil {
		return RecoveryStatus{}, err
	}
	if *r.ServerID == cm.id || !recoveryNonvoter(cm.cmState.configurations.committed, *r.ServerID) {
		return RecoveryStatus{}, errors.New("replacement is not a committed Nonvoter")
	}
	return cm.recoveryStatusLocked(), nil
}

func (cm *ConsensusModule) waitRecoveryApplied(ctx context.Context, checkpoint *RecoveryStatus) error {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		status, err := cm.recoveryStatusContext(ctx)
		if err != nil {
			return err
		}
		if status.Role == Dead.String() {
			return errors.New("source stopped before checkpoint was applied")
		}
		if status.CommittedIndex != checkpoint.CommittedIndex || status.LatestIndex != checkpoint.LatestIndex {
			return errors.New("configuration changed while waiting for checkpoint")
		}
		if status.AppliedIndex >= checkpoint.CommitIndex {
			checkpoint.AppliedIndex = status.AppliedIndex
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func recoveryNonvoter(cfg Configuration, id int) bool {
	for _, server := range cfg.ConfigServers {
		if int(server.ID) == id {
			return server.Suffrage == Nonvoter
		}
	}
	return false
}

// Состояние и набор файлов принимаются по значению и не изменяются.
//
//nolint:gocritic
func validateRecoveryCheckpoint(c RecoveryStatus, id int, set contract.RecoverySet) error {
	if c.AppliedIndex < c.CommitIndex || c.CommittedIndex != c.LatestIndex || !recoveryNonvoter(c.Committed, id) {
		return errors.New("invalid recovery checkpoint")
	}
	if set.State.CurrentTerm < c.Term {
		return errors.New("recovery source term precedes checkpoint")
	}
	meta := set.Snapshot
	boundary := -1
	cfg, index := Configuration{}, -1
	if meta != nil {
		if err := validateSnapshotSuffix(meta, set.Entries); err != nil {
			return err
		}
		boundary, cfg, index = meta.Index, meta.Configuration, meta.ConfigIndex
	}
	next := boundary + 1
	for _, entry := range set.Entries {
		if entry.Index <= boundary {
			continue
		}
		if entry.Index != next {
			return errors.New("recovery suffix is incomplete")
		}
		next++
		if entry.Type == LogConfiguration {
			decoded, err := DecodeConfiguration(entry.Data)
			if err != nil {
				return err
			}
			if err := checkConfiguration(decoded); err != nil {
				return err
			}
			cfg, index = decoded, entry.Index
		}
	}
	if next-1 < c.CommitIndex {
		return errors.New("recovery source does not cover checkpoint")
	}
	if index != c.CommittedIndex || !slices.Equal(cfg.ConfigServers, c.Committed.ConfigServers) || !recoveryNonvoter(cfg, id) {
		return errors.New("recovery source configuration differs from checkpoint")
	}
	return nil
}

func recoveryProgramRevision() (string, bool) {
	revision, modified := recoveryUnknown, false
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			switch setting.Key {
			case "vcs.revision":
				revision = setting.Value
			case "vcs.modified":
				modified = setting.Value == "true"
			}
		}
	}
	return revision, modified
}
