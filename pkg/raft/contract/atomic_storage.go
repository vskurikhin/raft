package contract

// PersistentState хранит текущий терм, голос и ссылку на выбранный снимок.
// VotedFor содержит идентификатор узла, за который отдан голос, или -1,
// если в текущем терме узел ещё не голосовал.
//
// Ссылка на снимок включает его идентификатор, индекс и терм последней
// включённой записи, а также конфигурацию кластера и её индекс.
// Если снимка нет, LastSnapshotIndex, LastSnapshotTerm и SnapshotConfigIndex
// равны -1, SnapshotID пуст, а SnapshotConfiguration.ConfigServers
// не содержит элементов.
type PersistentState struct {
	CurrentTerm, VotedFor, LastSnapshotIndex, LastSnapshotTerm int
	SnapshotID                                                 string
	SnapshotConfigIndex                                        int
	SnapshotConfiguration                                      Configuration
}

// StateWriteMode определяет изменение журнала при сохранении состояния.
type StateWriteMode uint8

const (
	// KeepLog сохраняет метаданные без изменения журнала.
	// Требуются пустой срез Entries и нулевой FromIndex.
	KeepLog StateWriteMode = iota
	// ReplaceSuffix заменяет записи с индекса FromIndex включительно
	// записями из Entries. Пустой срез Entries удаляет эту часть журнала.
	ReplaceSuffix
	// ReplaceLog заменяет весь журнал записями из Entries.
	// Этот режим обязателен при первом сохранении через StoreState.
	ReplaceLog
)

// StateWrite задаёт новое состояние и способ изменения журнала.
// StoreState копирует данные во время вызова. После его завершения
// вызывающий код может повторно использовать переданные буферы.
type StateWrite struct {
	State     PersistentState
	Mode      StateWriteMode
	FromIndex int
	Entries   []LogEntry
}

// AtomicStorage сохраняет метаданные Raft, ссылку на снимок и журнал
// как единое целое.
//
// LoadState возвращает независимые копии согласованного состояния
// и журнала. Перед возвратом файловое хранилище синхронизирует журнал
// и каталог с диском. Для пустого хранилища LoadState возвращает
// ErrLogNotFound, для данных прежнего формата — ErrLegacyState.
//
// Первое сохранение через StoreState требует режима ReplaceLog.
// После перехода на атомарное хранение раздельная запись метаданных
// Raft и журнала запрещена. При ошибке StoreState завершает процесс.
type AtomicStorage interface {
	LogStorage
	LoadState() (PersistentState, []LogEntry, error)
	StoreState(StateWrite) LogWriteResult
}
