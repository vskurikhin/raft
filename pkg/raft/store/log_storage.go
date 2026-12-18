package store

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// errLogMissing — ошибка попытки записи журнала до его создания.
// Для свежего узла требуется выполнить RewriteLog.
var errLogMissing = errors.New("log missing: initial persistence requires RewriteLog")

// logCache хранит закодированные записи журнала и смещение конца
// последнего полного пакета. Если последний пакет оборван, в кэше
// сохраняется признак обрыва, а записи этого пакета отбрасываются.
// При совместном доступе кэш защищён мьютексом хранилища.
type logCache struct {
	// exists отличает отсутствующий журнал от созданного пустого.
	exists bool

	// entries — кодированные записи принятого журнала в порядке индексов.
	entries []encodedLogEntry

	// validEnd — размер файла, соответствующий принятому журналу: конец
	// последнего целого пакета. При незавершённом хвосте меньше размера
	// файла.
	validEnd int

	// tail отмечает незавершённый последний пакет, отброшенный при загрузке.
	// До следующей записи принятый журнал нормализуется атомарной заменой.
	tail bool
}

// firstIndex возвращает индекс первой записи или 0, если записей нет.
// Ноль допустим и как индекс, поэтому для проверки пустоты существующего
// журнала служит empty.
func (c *logCache) firstIndex() int {
	if len(c.entries) == 0 {
		return 0
	}
	return c.entries[0].index
}

// lastIndex возвращает индекс последней записи или −1, если записей нет.
func (c *logCache) lastIndex() int {
	if len(c.entries) == 0 {
		return -1
	}
	return c.entries[len(c.entries)-1].index
}

// empty сообщает, что журнал существует, но не содержит записей.
func (c *logCache) empty() bool {
	return c.exists && len(c.entries) == 0
}

// encodedSuffixEqual сравнивает entries с суффиксом existing[keep:].
// Должны совпадать число записей, их индексы, термы, типы и все байты Data.
func encodedSuffixEqual(existing []encodedLogEntry, keep int, entries []encodedLogEntry) bool {
	if len(existing)-keep != len(entries) {
		return false
	}
	for i := range entries {
		saved := &existing[keep+i]
		proposed := &entries[i]
		if saved.index != proposed.index || saved.term != proposed.term ||
			saved.typ != proposed.typ || !bytes.Equal(saved.data, proposed.data) {
			return false
		}
	}
	return true
}

// checkStoreRange проверяет начальный индекс замены суффикса.
// Для пустого журнала допустим любой неотрицательный fromIndex, для
// непустого — от первого индекса до последнего плюс один включительно.
// Если переданы записи, индекс первой должен равняться fromIndex.
// Непрерывность индексов проверяется до вызова.
func checkStoreRange(cache *logCache, fromIndex int, entries []encodedLogEntry) error {
	if fromIndex < 0 {
		return fmt.Errorf("invalid fromIndex %d: log index must be non-negative", fromIndex)
	}
	if cache.empty() {
		if len(entries) > 0 && entries[0].index != fromIndex {
			return fmt.Errorf("first entry has index %d, want %d", entries[0].index, fromIndex)
		}
		return nil
	}
	first, last := cache.firstIndex(), cache.lastIndex()
	if fromIndex < first {
		return fmt.Errorf("fromIndex %d is below first log index %d", fromIndex, first)
	}
	if fromIndex > last+1 {
		return fmt.Errorf("fromIndex %d exceeds allowed index %d", fromIndex, last+1)
	}
	if len(entries) > 0 && entries[0].index != fromIndex {
		return fmt.Errorf("first entry has index %d, want %d", entries[0].index, fromIndex)
	}
	return nil
}

// decodeCachedEntries создаёт новый срез записей и заново декодирует Data.
// Поэтому изменения результата LoadLog или LoadState не затрагивают кэш
// и результаты других вызовов.
func decodeCachedEntries(entries []encodedLogEntry) ([]contract.LogEntry, error) {
	out := make([]contract.LogEntry, len(entries))
	for i := range entries {
		entry := &entries[i]
		value, err := decodeLogData(entry.typ, entry.data)
		if err != nil {
			return nil, fmt.Errorf("entry at index %d: %w", entry.index, err)
		}
		out[i] = contract.LogEntry{
			Index: entry.index,
			Term:  entry.term,
			Type:  entry.typ,
			Data:  value,
		}
	}
	return out, nil
}
