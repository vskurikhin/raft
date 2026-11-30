package store

import (
	"errors"
	"fmt"
	"path/filepath"
	"reflect"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// sOnlyUpgradeStorage сохраняет транзакцию импорта, заменяя только разбор скаляров.
func sOnlyUpgradeStorage(dir string, snapshots contract.SnapshotStore, write writeSeam) error {
	fs := &FileStorage{dir: dir, data: make(map[string][]byte), read: defaultReadSeam(), write: write}
	if err := fs.loadAll(); err != nil {
		return err
	}
	if !fs.journal.exists {
		return errors.New("legacy log.dat is missing")
	}
	parents, err := storageParents(dir)
	if err != nil {
		return err
	}
	fs.parents = parents
	if fs.atomic {
		_, _, err := fs.LoadState()
		return err
	}
	source, err := sOnlyReadUpgradeSource(fs, snapshots)
	if err != nil {
		return err
	}
	// Повторная проверка выполняется до первого изменения каталога данных.
	check := &FileStorage{dir: dir, data: make(map[string][]byte), read: defaultReadSeam(), write: write}
	if err := check.loadAll(); err != nil {
		return err
	}
	again, err := sOnlyReadUpgradeSource(check, snapshots)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(source, again) {
		return errors.New("migration source changed")
	}
	if err := anchorUpgradeSnapshot(dir, source, write); err != nil {
		return err
	}
	for _, parent := range parents {
		if err := write.syncDir(parent); err != nil {
			return err
		}
	}
	if err := createUpgradeBackup(dir, source, write); err != nil {
		return err
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	_, err = fs.writeAtomicLocked(atomicBase, source.state, source.entries)
	return err
}

func sOnlyReadUpgradeSource(fs *FileStorage, snapshots contract.SnapshotStore) (*upgradeSource, error) {
	source := &upgradeSource{files: make(map[string][]byte), snapshotFiles: make(map[string][]byte)}
	source.state.LastSnapshotIndex, source.state.LastSnapshotTerm, source.state.SnapshotConfigIndex = -1, -1, -1
	keys := []string{stateTermKey, stateVoteKey, stateSnapshotIndexKey, stateSnapshotTermKey}
	fields := []*int{
		&source.state.CurrentTerm, &source.state.VotedFor,
		&source.state.LastSnapshotIndex, &source.state.LastSnapshotTerm,
	}
	_, hasIndex := fs.data[stateSnapshotIndexKey]
	_, hasTerm := fs.data[stateSnapshotTermKey]
	if hasIndex != hasTerm {
		return nil, errors.New("incomplete legacy snapshot pair")
	}
	for i, key := range keys {
		payload, ok := fs.data[key]
		if !ok {
			if i < 2 {
				return nil, fmt.Errorf("missing legacy key %s", key)
			}
			continue
		}
		value, err := gsi1DecodeScalar(payload, true)
		if err != nil {
			return nil, fmt.Errorf("decode %s: %w", key, err)
		}
		*fields[i] = value
	}
	for _, name := range append([]string{_logFileName}, scalarUpgradeNames(fs.data)...) {
		data, err := readUpgradeFile(filepath.Join(fs.dir, name))
		if err != nil {
			return nil, err
		}
		source.files[name] = data
	}
	if _, err := decodeCachedEntries(fs.journal.entries); err != nil {
		return nil, err
	}
	source.entries = fs.journal.entries
	if err := selectUpgradeSnapshot(fs.dir, snapshots, source); err != nil {
		return nil, err
	}
	if err := validateAtomicState(source.state, source.entries); err != nil {
		return nil, err
	}
	return source, nil
}
