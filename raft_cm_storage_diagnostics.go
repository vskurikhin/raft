package raft

import "time"

// storagePersistenceStats — необязательный интерфейс хранилища.
// PersistenceStats возвращает число записей по ключам и суммарное время
// успешной синхронизации отдельно для файлов и каталога. Время указано
// в наносекундах.
type storagePersistenceStats interface {
	PersistenceStats() (writes int, fileSyncNS int64, dirSyncNS int64)
}

// storageWriteCounter — необязательный интерфейс для получения числа
// фактических записей по ключам без данных о времени синхронизации.
type storageWriteCounter interface {
	WriteCount() int
}

// Признаки доступности статистики хранилища в периодическом отчёте.
const (
	// _statsStorageFull означает, что доступны число записей и суммарное
	// время синхронизации файлов и каталога по отдельности.
	_statsStorageFull = "full"
	// _statsStorageWriteCount — доступно только число фактических записей.
	_statsStorageWriteCount = "write_count"
)

// storageDiagnostics хранит показатели хранилища на момент опроса.
// Флаги отличают отсутствующие данные от нулевых показателей.
// Нулевое значение структуры означает, что статистика недоступна.
type storageDiagnostics struct {
	// available — снимок снят: возможность у хранилища существует.
	available bool
	// at — момент снятия снимка в наносекундах эпохи Unix.
	at int64
	// writes, writesOK — число фактически успешных записей ключей.
	writes   int64
	writesOK bool
	// fileSyncNS, fileSyncOK — сумма длительностей успешных f.Sync.
	fileSyncNS int64
	fileSyncOK bool
	// dirSyncNS, dirSyncOK — сумма длительностей успешных syncDir.
	dirSyncNS int64
	dirSyncOK bool
}

// group возвращает признак доступности статистики хранилища.
// Он различает полный набор показателей, один счётчик записей
// и отсутствие данных.
func (d storageDiagnostics) group() string {
	switch {
	case d.fileSyncOK && d.dirSyncOK:
		return _statsStorageFull
	case d.writesOK:
		return _statsStorageWriteCount
	default:
		return _statsGroupUnavailable
	}
}

// takeStorageDiagnostics запрашивает показатели через PersistenceStats.
// Если этот метод отсутствует, использует WriteCount. Если хранилища
// нет или оно не поддерживает ни один из методов, возвращает нулевое
// значение storageDiagnostics. Метод publishStats вызывает эту функцию
// после освобождения cm.mu.
func takeStorageDiagnostics(storage Storage) storageDiagnostics {
	if IsNilInterface(storage) {
		return storageDiagnostics{}
	}
	if provider, ok := storage.(storagePersistenceStats); ok {
		at := time.Now().UnixNano()
		writes, fileSyncNS, dirSyncNS := provider.PersistenceStats()
		return storageDiagnostics{
			available:  true,
			at:         at,
			writes:     int64(writes),
			writesOK:   true,
			fileSyncNS: fileSyncNS,
			fileSyncOK: true,
			dirSyncNS:  dirSyncNS,
			dirSyncOK:  true,
		}
	}
	if counter, ok := storage.(storageWriteCounter); ok {
		at := time.Now().UnixNano()
		return storageDiagnostics{
			available: true,
			at:        at,
			writes:    int64(counter.WriteCount()),
			writesOK:  true,
		}
	}
	return storageDiagnostics{}
}
