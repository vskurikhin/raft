package raft

import (
	"errors"
	"fmt"
	"io"
	"log"
	"slices"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// initAtomicSnapshots включает управляемое хранение снимков, если
// хранилище задано. Режим включают до первого вызова Create и запуска
// горутин. Отключить его нельзя.
func (cm *ConsensusModule) initAtomicSnapshots() error {
	if IsNilInterface(cm.snapshotStore) {
		return nil
	}
	managed, ok := cm.snapshotStore.(contract.ManagedSnapshotStore)
	if !ok {
		return errors.New("atomic storage requires managed snapshots")
	}
	if err := managed.EnableManagedRetention(); err != nil {
		return fmt.Errorf("enable managed snapshots: %w", err)
	}
	cm.managedSnapshots = managed
	return nil
}

func validateSnapshotReference(expected, actual *SnapshotMeta) error {
	if actual == nil || expected == nil || actual.Version != ProtocolVersion || actual.ID != expected.ID ||
		actual.Index != expected.Index || actual.Term != expected.Term || actual.ConfigIndex != expected.ConfigIndex ||
		!slices.Equal(actual.Configuration.ConfigServers, expected.Configuration.ConfigServers) {
		return errors.New("snapshot metadata does not match persistent reference")
	}
	return checkConfiguration(actual.Configuration)
}

func validateSnapshotSuffix(meta *SnapshotMeta, entries []LogEntry) error {
	if err := checkRetainedSnapshotConfiguration(meta, entries); err != nil {
		return err
	}
	next := meta.Index + 1
	for _, entry := range entries {
		if entry.Index == meta.Index && entry.Term != meta.Term {
			return errors.New("snapshot term disagrees with retained boundary")
		}
		if entry.Index <= meta.Index {
			continue
		}
		if entry.Index != next || entry.Term < meta.Term {
			return errors.New("snapshot log suffix is inconsistent")
		}
		next++
	}
	return nil
}

func (cm *ConsensusModule) restoreAtomicSnapshot() error {
	expected := cm.cmState.snapshotMeta
	if expected == nil {
		return nil
	}
	if err := validateInstallMeta(expected, cm.cmState.currentTerm); err != nil {
		return err
	}
	if IsNilInterface(cm.snapshotStore) {
		return errors.New("atomic state requires an unavailable snapshot base")
	}
	meta, reader, err := cm.snapshotStore.Open(expected.ID)
	if err != nil {
		return fmt.Errorf("open active snapshot %s: %w", expected.ID, err)
	}
	wrapped := &restoreReader{reader: reader}
	if err := validateSnapshotReference(expected, meta); err != nil {
		return errors.Join(err, wrapped.Close())
	}
	if err := validateSnapshotSuffix(meta, cm.cmState.log); err != nil {
		return errors.Join(err, wrapped.Close())
	}
	cfg, err := snapshotConfigurations(meta, cm.cmState.log)
	if err != nil {
		return errors.Join(err, wrapped.Close())
	}
	cm.cmState.configurations = cfg
	if err := restoreFSM(cm.fsm, wrapped); err != nil {
		return fmt.Errorf("restore active snapshot: %w", err)
	}
	cm.cmState.fsmAppliedIndex = meta.Index
	cm.cmState.lastApplied, cm.cmState.commitIndex = meta.Index, meta.Index
	return nil
}

// openSnapshotForSend выбирает и открывает снимок под защитой snapshotMu.
// При атомарном сохранении состояния метод также сверяет метаданные
// снимка с сохранённой ссылкой. Блокировка снимается до отправки.
// Вызывающий код обязан закрыть полученный поток даже при ошибке
// подготовки запроса InstallSnapshot.
func (cm *ConsensusModule) openSnapshotForSend(term int) (*SnapshotMeta, io.ReadCloser, error) {
	cm.snapshotMu.Lock()
	defer cm.snapshotMu.Unlock()
	expected, err := cm.snapshotReferenceForSend(term)
	if err != nil {
		return nil, nil, err
	}
	if expected == nil {
		snapshots, err := cm.snapshotStore.List()
		if err != nil {
			return nil, nil, err
		}
		if len(snapshots) == 0 || snapshots[0] == nil || snapshots[0].ID == "" {
			return nil, nil, errors.New("no snapshot available")
		}
		expected = snapshots[0]
	}
	meta, reader, err := cm.snapshotStore.Open(expected.ID)
	if err != nil {
		return nil, nil, err
	}
	if cm.atomicStorage != nil {
		if err := validateSnapshotReference(expected, meta); err != nil {
			return nil, nil, errors.Join(err, reader.Close())
		}
	}
	return meta, reader, nil
}

//nolint:nilnil // nil без ошибки означает выбор через List в режиме без атомарного состояния.
func (cm *ConsensusModule) snapshotReferenceForSend(term int) (*SnapshotMeta, error) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if !cm.isLeaderForTermLocked(term) {
		return nil, ErrLeadershipLost
	}
	if cm.atomicStorage == nil {
		return nil, nil
	}
	if cm.cmState.snapshotMeta == nil {
		return nil, errors.New("no active snapshot available")
	}
	copied := copySnapshotMeta(cm.cmState.snapshotMeta)
	return &copied, nil
}

// reapActiveSnapshot поручает хранилищу удалить устаревшие снимки,
// сохранив активный. Вызывается под защитой snapshotMu. Если управляемое
// хранение снимков отключено, метод возвращает nil без очистки.
func (cm *ConsensusModule) reapActiveSnapshot() error {
	if cm.managedSnapshots == nil {
		return nil
	}
	cm.mu.Lock()
	id := ""
	if cm.cmState.snapshotMeta != nil {
		id = cm.cmState.snapshotMeta.ID
	}
	cm.mu.Unlock()
	if err := cm.managedSnapshots.ReapSnapshots(id); err != nil {
		log.Printf("raft: reap active snapshot %s: %v", id, err)
		return fmt.Errorf("reap snapshots: %w", err)
	}
	return nil
}
