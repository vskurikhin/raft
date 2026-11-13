package contract

// PersistentState — постоянные метаданные и выбранная основа снимка.
type PersistentState struct {
	CurrentTerm, VotedFor, LastSnapshotIndex, LastSnapshotTerm int
	SnapshotID                                                 string
	SnapshotConfigIndex                                        int
	SnapshotConfiguration                                      Configuration
}

// StateWriteMode определяет изменение журнала при сохранении состояния.
type StateWriteMode uint8

const (
	// KeepLog сохраняет метаданные без изменения журнала; Entries пусты, FromIndex равен нулю.
	KeepLog StateWriteMode = iota
	// ReplaceSuffix заменяет суффикс от FromIndex.
	ReplaceSuffix
	// ReplaceLog заменяет весь журнал.
	ReplaceLog
)

// StateWrite описывает единый переход постоянного состояния.
// Entries читаются синхронно; хранилище не сохраняет изменяемые ссылки.
type StateWrite struct {
	State     PersistentState
	Mode      StateWriteMode
	FromIndex int
	Entries   []LogEntry
}

// AtomicStorage сохраняет метаданные, основу снимка и журнал совместно.
// LoadState закрепляет принятое состояние до возврата независимой копии.
// Пустое хранилище возвращает ErrLogNotFound, прежний формат — ErrLegacyState.
// Первое сохранение выполняется через ReplaceLog. Ошибка публичной записи
// завершает процесс до успешного возврата. Прежние отдельные записи
// метаданных и журнала после StoreState запрещены.
type AtomicStorage interface {
	LogStorage
	LoadState() (PersistentState, []LogEntry, error)
	StoreState(StateWrite) LogWriteResult
}
