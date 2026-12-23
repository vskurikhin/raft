package store

import (
	"errors"
	"fmt"
	"log"
	"path/filepath"
	"reflect"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

var (
	_ contract.AtomicStorage = (*MapStorage)(nil)
	_ contract.AtomicStorage = (*FileStorage)(nil)
)

func legacyState(data map[string][]byte, journal bool) bool {
	if journal {
		return true
	}
	for key := range data {
		if isStateKey(key) {
			return true
		}
	}
	return false
}

func legacyWrite(atomic bool, key string) error {
	if atomic && (isStateKey(key) || key == _logKey) {
		return errAtomicWrite
	}
	if key == _logKey {
		return errors.New("key log is reserved: use LogStorage operations to write the log")
	}
	return nil
}

// Требует удержания ms.mu.
func (ms *MapStorage) checkLegacyWriteLocked(key string) error { return legacyWrite(ms.atomic, key) }

// Требует удержания fs.mu.
func (fs *FileStorage) checkLegacyWriteLocked(key string) error { return legacyWrite(fs.atomic, key) }

// LoadState возвращает независимые копии согласованного состояния Raft и журнала.
func (ms *MapStorage) LoadState() (contract.PersistentState, []contract.LogEntry, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if !ms.atomic {
		if legacyState(ms.m, ms.logExists) {
			return contract.PersistentState{}, nil, contract.ErrLegacyState
		}
		return contract.PersistentState{}, nil, contract.ErrLogNotFound
	}
	entries, err := decodeCachedEntries(ms.logEntries)
	return clonePersistentState(ms.state), entries, err
}

// StoreState сохраняет состояние Raft и журнал под одной блокировкой.
//
//nolint:gocritic // AtomicStorage требует StateWrite по значению. При log.Fatalf отложенный вызов Unlock не выполняется.
func (ms *MapStorage) StoreState(write contract.StateWrite) contract.LogWriteResult {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if err := ms.storeStateLocked(write); err != nil {
		log.Fatalf("MapStorage.StoreState: %v", err)
	}
	return contract.LogWriteResult{}
}

// Требует удержания ms.mu.
//
//nolint:gocritic // В локальной копии write заменяем State, отдельно копируя срез ConfigServers.
func (ms *MapStorage) storeStateLocked(write contract.StateWrite) error {
	write.State = clonePersistentState(write.State)
	if !ms.atomic && legacyState(ms.m, ms.logExists) {
		return contract.ErrLegacyState
	}
	entries, err := prepareAtomicWrite(ms.state, ms.logEntries, ms.atomic, write)
	if err != nil {
		return err
	}
	ms.state = clonePersistentState(write.State)
	ms.logEntries = entries
	ms.logExists = true
	ms.atomic = true
	return nil
}

//nolint:gocritic // Проверяем переход по копиям структур, не изменяя данные исходных срезов.
func prepareAtomicWrite(
	old contract.PersistentState, existing []encodedLogEntry, atomic bool, write contract.StateWrite,
) ([]encodedLogEntry, error) {
	if atomic {
		if err := validateStateTransition(old, write.State); err != nil {
			return nil, err
		}
	}
	entries, err := atomicEntries(existing, atomic, write)
	if err != nil {
		return nil, err
	}
	if err := validateAtomicState(write.State, entries); err != nil {
		return nil, err
	}
	return entries, nil
}

// LoadState возвращает независимые копии согласованного состояния Raft
// и журнала. Если последний пакет неполный, метод переписывает журнал
// без него. Перед возвратом метод синхронизирует файл журнала и каталог
// с диском.
func (fs *FileStorage) LoadState() (contract.PersistentState, []contract.LogEntry, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if !fs.atomic {
		if legacyState(fs.data, fs.journal.exists) {
			return contract.PersistentState{}, nil, contract.ErrLegacyState
		}
		return contract.PersistentState{}, nil, contract.ErrLogNotFound
	}
	if err := fs.stabilizeParentsLocked(); err != nil {
		return contract.PersistentState{}, nil, err
	}
	if fs.journal.tail {
		if _, err := fs.writeAtomicLocked(atomicBase, fs.state, fs.journal.entries); err != nil {
			return contract.PersistentState{}, nil, err
		}
		fs.journal.tail = false
		fs.statePackets = 0
	} else {
		if err := fs.stabilizeAtomicLocked(); err != nil {
			return contract.PersistentState{}, nil, err
		}
	}
	fs.stabilized = true
	entries, err := decodeCachedEntries(fs.journal.entries)
	return clonePersistentState(fs.state), entries, err
}

// Требует удержания fs.mu.
func (fs *FileStorage) stabilizeAtomicLocked() error {
	f, size, err := fs.write.openLog(fs.dir, _logFileName)
	if err != nil {
		return err
	}
	if size != int64(fs.journal.validEnd) {
		return errors.Join(errors.New("atomic log size changed"), fs.write.closeFile(f))
	}
	err = fs.write.syncFile(f)
	err = errors.Join(err, fs.write.closeFile(f))
	if err != nil {
		return err
	}
	return fs.write.syncDir(fs.dir)
}

// StoreState сохраняет состояние Raft и изменения журнала одним пакетом.
// Метод обновляет данные в памяти после синхронизации с диском.
// Если состояние и журнал не изменились, файл уже синхронизирован
// и все пакеты полны, метод пропускает запись.
//
//nolint:gocritic // AtomicStorage требует StateWrite по значению. При log.Fatalf отложенный вызов Unlock не выполняется.
func (fs *FileStorage) StoreState(write contract.StateWrite) contract.LogWriteResult {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	result, err := fs.storeStateLocked(write)
	if err != nil {
		log.Fatalf("FileStorage.StoreState: %v", err)
	}
	return result
}

// Требует удержания fs.mu.
//
//nolint:gocritic // В локальной копии write заменяем State, отдельно копируя срез ConfigServers.
func (fs *FileStorage) storeStateLocked(write contract.StateWrite) (contract.LogWriteResult, error) {
	write.State = clonePersistentState(write.State)
	if !fs.atomic && legacyState(fs.data, fs.journal.exists) {
		return contract.LogWriteResult{}, contract.ErrLegacyState
	}
	entries, err := prepareAtomicWrite(fs.state, fs.journal.entries, fs.atomic, write)
	if err != nil {
		return contract.LogWriteResult{}, err
	}
	if err := fs.stabilizeParentsLocked(); err != nil {
		return contract.LogWriteResult{}, err
	}
	unchanged := fs.atomic && reflect.DeepEqual(fs.state, write.State) && encodedSuffixEqual(fs.journal.entries, 0, entries)
	if unchanged && !fs.journal.tail && fs.stabilized {
		return contract.LogWriteResult{}, nil
	}
	kind := atomicBase
	packetEntries := entries
	if fs.atomic && fs.stabilized && !fs.journal.tail && fs.statePackets < atomicStateLimit && sameSnapshot(fs.state, write.State) {
		if encodedSuffixEqual(fs.journal.entries, 0, entries) {
			kind = atomicState
			packetEntries = nil
		} else if write.Mode == contract.ReplaceSuffix && len(entries) > len(fs.journal.entries) &&
			encodedSuffixEqual(entries[:len(fs.journal.entries)], 0, fs.journal.entries) {
			kind = atomicAppend
			packetEntries = entries[len(fs.journal.entries):]
		}
	}
	written, err := fs.writeAtomicLocked(kind, write.State, packetEntries)
	if err != nil {
		return contract.LogWriteResult{}, err
	}
	fs.state = clonePersistentState(write.State)
	fs.journal.entries = entries
	fs.journal.exists = true
	fs.journal.tail = false
	fs.atomic = true
	fs.stabilized = true
	fs.hasData = true
	switch kind {
	case atomicBase:
		fs.statePackets = 0
	case atomicState:
		fs.statePackets++
	}
	return contract.LogWriteResult{BytesWritten: uint64(written), Writes: 1}, nil
}

// Требует удержания fs.mu. При ошибке fs.journal.validEnd не меняется.
//
//nolint:gocritic // Передаём копию состояния для записи пакета. Срез ConfigServers только читаем.
func (fs *FileStorage) writeAtomicLocked(kind byte, state contract.PersistentState, entries []encodedLogEntry) (int, error) {
	packet, err := encodeAtomicPacket(kind, state, entries)
	if err != nil {
		return 0, err
	}
	if kind != atomicBase {
		f, size, err := fs.write.openLog(fs.dir, _logFileName)
		if err != nil {
			return 0, err
		}
		if size != int64(fs.journal.validEnd) {
			return 0, errors.Join(errors.New("atomic log size changed"), fs.write.closeFile(f))
		}
		if err := fs.write.writeLog(f, packet, size); err != nil {
			return 0, errors.Join(err, fs.write.closeFile(f))
		}
		err = fs.write.syncFile(f)
		err = errors.Join(err, fs.write.closeFile(f))
		if err != nil {
			return 0, err
		}
		fs.journal.validEnd += len(packet)
		return len(packet), nil
	}
	path := filepath.Join(fs.dir, _logFileName)
	tmp := path + _tmpFileSuffix
	f, err := fs.write.createTmp(fs.dir, tmp)
	if err != nil {
		return 0, err
	}
	if err := fs.write.writeHeader(f, encodeAtomicHeader()); err != nil {
		return 0, errors.Join(err, fs.write.closeFile(f))
	}
	if err := fs.write.writePayload(f, packet); err != nil {
		return 0, errors.Join(err, fs.write.closeFile(f))
	}
	err = fs.write.syncFile(f)
	err = errors.Join(err, fs.write.closeFile(f))
	if err != nil {
		return 0, err
	}
	if err := fs.write.rename(fs.dir, tmp, path); err != nil {
		return 0, fmt.Errorf("publish atomic log: %w", err)
	}
	if err := fs.write.syncDir(fs.dir); err != nil {
		return 0, err
	}
	fs.journal.validEnd = logFileHeaderSize + len(packet)
	return fs.journal.validEnd, nil
}

// Требует удержания fs.mu.
// Синхронизирует с диском каталог данных и его родительские каталоги
// вплоть до корня файловой системы.
func (fs *FileStorage) stabilizeParentsLocked() error {
	for _, dir := range fs.parents {
		if err := fs.write.syncDir(dir); err != nil {
			return fmt.Errorf("sync storage parent %s: %w", dir, err)
		}
	}
	fs.parents = nil
	return nil
}
