package store

import (
	"log"
	"slices"
	"sync"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// MapStorage — хранилище в памяти для тестов. Оно копирует значения
// при записи и чтении, хранит записи журнала в закодированном виде
// и не моделирует дисковые операции и их сбои.
type MapStorage struct {
	// Режим и постоянные метаданные защищены mu.
	atomic bool
	state  contract.PersistentState

	mu sync.Mutex
	m  map[string][]byte

	// logExists отличает отсутствующий журнал от созданного пустого.
	logExists bool

	// logEntries — собственное кодированное представление журнала.
	logEntries []encodedLogEntry
}

var (
	_ contract.Storage    = (*MapStorage)(nil)
	_ contract.LogStorage = (*MapStorage)(nil)
)

// NewMapStorage создаёт пустое хранилище в памяти.
func NewMapStorage() *MapStorage {
	m := make(map[string][]byte)
	return &MapStorage{
		m: m,
	}
}

// Get возвращает копию значения и признак наличия ключа. Для отсутствующего
// ключа и зарезервированного ключа "log" возвращает nil и false.
// В атомарном режиме значения ключей состояния Raft кодируются заново
// в формате gob при каждом чтении.
//
//nolint:gocritic // При log.Fatalf отложенный вызов Unlock не выполняется.
func (ms *MapStorage) Get(key string) ([]byte, bool) {
	if key == _logKey {
		return nil, false
	}
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if ms.atomic && isStateKey(key) {
		value, err := stateScalar(ms.state, key)
		if err != nil {
			log.Fatalf("MapStorage.Get: %v", err)
		}
		return value, true
	}
	v, found := ms.m[key]
	return slices.Clone(v), found
}

// Set сохраняет копию значения по ключу. Попытка записи по ключу "log"
// завершает процесс через log.Fatalf. В атомарном режиме это ограничение
// действует и для ключей currentTerm, votedFor, lastSnapshotIndex
// и lastSnapshotTerm. Для сохранения состояния и журнала в этом режиме
// используйте StoreState.
//
//nolint:gocritic // При log.Fatalf отложенный вызов Unlock не выполняется.
func (ms *MapStorage) Set(key string, value []byte) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if err := ms.checkLegacyWriteLocked(key); err != nil {
		log.Fatalf("MapStorage.Set: %v", err)
	}
	ms.m[key] = slices.Clone(value)
}

// HasData возвращает true при наличии скалярного ключа либо созданного
// журнала, включая пустой.
func (ms *MapStorage) HasData() bool {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	return len(ms.m) > 0 || ms.logExists
}

// StoreLogEntries заменяет суффикс существующего журнала с индекса fromIndex.
// Если entries пуст, метод удаляет этот суффикс. При успехе Writes
// и BytesWritten равны нулю. В атомарном режиме вызов завершает процесс,
// поэтому для изменения журнала используйте StoreState.
//
//nolint:gocritic // При log.Fatalf отложенный вызов Unlock не выполняется.
func (ms *MapStorage) StoreLogEntries(fromIndex int, entries []contract.LogEntry) contract.LogWriteResult {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if err := ms.storeLogEntriesLocked(fromIndex, entries); err != nil {
		log.Fatalf("MapStorage.StoreLogEntries: %v", err)
	}
	return contract.LogWriteResult{}
}

// RewriteLog создаёт журнал или полностью заменяет его содержимое.
// Если entries пуст, журнал будет пустым. При успехе Writes и BytesWritten
// равны нулю. В атомарном режиме вызов завершает процесс, поэтому для
// замены журнала используйте StoreState.
//
//nolint:gocritic // При log.Fatalf отложенный вызов Unlock не выполняется.
func (ms *MapStorage) RewriteLog(entries []contract.LogEntry) contract.LogWriteResult {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if err := ms.rewriteLogLocked(entries); err != nil {
		log.Fatalf("MapStorage.RewriteLog: %v", err)
	}
	return contract.LogWriteResult{}
}

// LoadLog возвращает независимую копию записей журнала, включая данные
// каждой записи. Если журнал ещё не создан, метод возвращает ошибку
// contract.ErrLogNotFound.
func (ms *MapStorage) LoadLog() ([]contract.LogEntry, error) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	return ms.loadLogLocked()
}

// storeLogEntriesLocked заменяет суффикс журнала начиная с индекса fromIndex.
// Требует удержания ms.mu.
func (ms *MapStorage) storeLogEntriesLocked(fromIndex int, entries []contract.LogEntry) error {
	if ms.atomic {
		return errAtomicWrite
	}
	if !ms.logExists {
		return errLogMissing
	}
	encoded, err := encodeLogEntries(entries)
	if err != nil {
		return err
	}
	cache := logCache{exists: true, entries: ms.logEntries}
	if err := checkStoreRange(&cache, fromIndex, encoded); err != nil {
		return err
	}
	if len(encoded) == 0 && (len(ms.logEntries) == 0 || fromIndex == cache.lastIndex()+1) {
		return nil
	}
	if len(ms.logEntries) == 0 || fromIndex == cache.lastIndex()+1 {
		ms.logEntries = append(ms.logEntries, encoded...)
		return nil
	}
	keep := fromIndex - cache.firstIndex()
	combined := make([]encodedLogEntry, 0, keep+len(encoded))
	combined = append(combined, ms.logEntries[:keep]...)
	combined = append(combined, encoded...)
	ms.logEntries = combined
	return nil
}

// rewriteLogLocked создаёт журнал или заменяет его целиком.
// Требует удержания ms.mu.
func (ms *MapStorage) rewriteLogLocked(entries []contract.LogEntry) error {
	if ms.atomic {
		return errAtomicWrite
	}
	encoded, err := encodeLogEntries(entries)
	if err != nil {
		return err
	}
	ms.logExists = true
	ms.logEntries = encoded
	return nil
}

// loadLogLocked возвращает независимую копию записей журнала.
// Требует удержания ms.mu.
func (ms *MapStorage) loadLogLocked() ([]contract.LogEntry, error) {
	if !ms.logExists {
		return nil, contract.ErrLogNotFound
	}
	return decodeCachedEntries(ms.logEntries)
}
