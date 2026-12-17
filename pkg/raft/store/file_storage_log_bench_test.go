package store

import (
	"fmt"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// logBenchValueSize — размер Data одной записи во всех точках
// замера: 128 байт.
const logBenchValueSize = 128

// logBenchCompactionEvery задаёт порог в 3000 добавленных записей.
// Начиная с итерации, на которой достигнут порог, журнал целиком
// перезаписывается на каждой итерации.
const logBenchCompactionEvery = 3000

// logBenchBatch хранит записи с заранее выделенными буферами Data.
// После возврата StoreLogEntries буферы можно заполнять заново.
// Память для них выделяется до начала замера и не учитывается в B/op.
type logBenchBatch struct {
	entries []contract.LogEntry
}

// newLogBenchBatch создаёт набор из count записей с буферами Data.
func newLogBenchBatch(count int) *logBenchBatch {
	entries := make([]contract.LogEntry, count)
	for i := range entries {
		entries[i] = contract.LogEntry{
			Type: contract.LogCommand,
			Data: make([]byte, logBenchValueSize),
		}
	}
	return &logBenchBatch{entries: entries}
}

// fill обновляет индексы и содержимое Data на месте и возвращает записи.
func (pool *logBenchBatch) fill(first int, tag byte) []contract.LogEntry {
	for i := range pool.entries {
		entry := &pool.entries[i]
		entry.Index = first + i
		entry.Term = 1
		data := entry.Data
		if data == nil {
			panic("буфер Data потерян")
		}
		for j := range data {
			data[j] = byte((first+i+j)%251) ^ tag
		}
	}
	return pool.entries
}

// benchLogDeltas — фактические счётчики записи за измеряемое окно.
type benchLogDeltas struct {
	Batches      uint64
	Bytes        uint64
	ScalarWrites int64
}

// reportLogDeltas выводит средние значения за одну операцию.
// batches/op и journalBytes/op показывают число записанных пакетов
// и объём записи журнала в байтах, scalarWrites/op — число записей
// отдельных ключей.
func reportLogDeltas(b *testing.B, delta benchLogDeltas) {
	perOp := func(value float64) float64 { return value / float64(b.N) }
	b.ReportMetric(perOp(float64(delta.Batches)), "batches/op")
	b.ReportMetric(perOp(float64(delta.Bytes)), "journalBytes/op")
	b.ReportMetric(perOp(float64(delta.ScalarWrites)), "scalarWrites/op")
}

// BenchmarkLogAppend измеряет добавление N записей за вызов
// StoreLogEntries. Начальный журнал длиной L создаётся до замера.
// Как только число добавленных записей достигает 3000, в этой и каждой
// следующей итерации измеряется также время чтения и полной перезаписи
// журнала. В batches/op и journalBytes/op входят только результаты
// StoreLogEntries.
func BenchmarkLogAppend(b *testing.B) {
	for _, length := range []int{128, 1280, 4096} {
		for _, add := range []int{1, 8, 64} {
			b.Run(fmt.Sprintf("L%d_N%d", length, add), func(b *testing.B) {
				benchLogAppendCase(b, length, add)
			})
		}
	}
}

// benchLogAppendCase выполняет один случай добавления.
func benchLogAppendCase(b *testing.B, length, add int) {
	fs := NewFileStorage(b.TempDir())
	fs.RewriteLog(newLogBenchBatch(length).fill(0, 0))
	pool := newLogBenchBatch(add)
	next := length
	before := readStorageStats(fs)
	var batches, written uint64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result := fs.StoreLogEntries(next, pool.fill(next, byte(i)))
		batches += result.Writes
		written += result.BytesWritten
		next += add
		if next-length >= logBenchCompactionEvery {
			compactLogBench(b, fs)
		}
	}
	b.StopTimer()
	reportLogDeltas(b, diffStorageStats(before, readStorageStats(fs), batches, written))
}

// compactLogBench читает весь журнал через LoadLog и записывает
// те же записи одним пакетом через RewriteLog. Число записей сохраняется.
func compactLogBench(b *testing.B, fs *FileStorage) {
	b.Helper()
	entries, err := fs.LoadLog()
	if err != nil {
		b.Fatalf("LoadLog при уплотнении: %v", err)
	}
	fs.RewriteLog(entries)
}

// BenchmarkLogConflict измеряет замену последних k записей журнала
// записями с другими данными. Замена включает синхронизацию нового
// файла и каталога с диском.
func BenchmarkLogConflict(b *testing.B) {
	for _, length := range []int{128, 1280, 4096} {
		for _, replace := range []int{1, 8, 64} {
			b.Run(fmt.Sprintf("L%d_K%d", length, replace), func(b *testing.B) {
				benchLogConflictCase(b, length, replace)
			})
		}
	}
}

// benchLogConflictCase выполняет один случай конфликтной замены.
func benchLogConflictCase(b *testing.B, length, replace int) {
	fs := NewFileStorage(b.TempDir())
	fs.RewriteLog(newLogBenchBatch(length).fill(0, 0))
	pool := newLogBenchBatch(replace)
	from := length - replace
	before := readStorageStats(fs)
	var batches, written uint64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result := fs.StoreLogEntries(from, pool.fill(from, byte(i+1)))
		batches += result.Writes
		written += result.BytesWritten
	}
	b.StopTimer()
	reportLogDeltas(b, diffStorageStats(before, readStorageStats(fs), batches, written))
}

// BenchmarkLogRewrite измеряет полную замену журнала длины L.
func BenchmarkLogRewrite(b *testing.B) {
	for _, length := range []int{128, 1280, 4096} {
		b.Run(fmt.Sprintf("L%d", length), func(b *testing.B) {
			fs := NewFileStorage(b.TempDir())
			entries := newLogBenchBatch(length).fill(0, 0)
			before := readStorageStats(fs)
			var batches, written uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				result := fs.RewriteLog(entries)
				batches += result.Writes
				written += result.BytesWritten
			}
			b.StopTimer()
			reportLogDeltas(b, diffStorageStats(before, readStorageStats(fs), batches, written))
		})
	}
}

// BenchmarkLogRewriteEmpty измеряет пустое усечение: полную замену пустым
// журналом.
func BenchmarkLogRewriteEmpty(b *testing.B) {
	fs := NewFileStorage(b.TempDir())
	fs.RewriteLog(newLogBenchBatch(128).fill(0, 0))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fs.RewriteLog(nil)
	}
	b.StopTimer()
}

// BenchmarkLogRewriteConfig измеряет полную замену журнала из записей типа
// LogConfiguration — отдельно от командных записей.
func BenchmarkLogRewriteConfig(b *testing.B) {
	fs := NewFileStorage(b.TempDir())
	entries := newLogBenchBatch(128).fill(0, 0)
	for i := range entries {
		entries[i].Type = contract.LogConfiguration
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fs.RewriteLog(entries)
	}
	b.StopTimer()
}

// BenchmarkLogNoop измеряет повторную передачу уже сохранённых записей
// в StoreLogEntries и проверяет, что Writes и BytesWritten равны нулю.
func BenchmarkLogNoop(b *testing.B) {
	fs := NewFileStorage(b.TempDir())
	fs.RewriteLog(newLogBenchBatch(128).fill(0, 0))
	pool := newLogBenchBatch(8)
	batch := pool.fill(128, 0)
	if result := fs.StoreLogEntries(128, batch); result.Writes == 0 {
		b.Fatalf("подготовка no-op не выполнила запись")
	}
	before := readStorageStats(fs)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if result := fs.StoreLogEntries(128, batch); result.Writes != 0 || result.BytesWritten != 0 {
			b.Fatalf("логический no-op выполнил ввод-вывод: %+v", result)
		}
	}
	b.StopTimer()
	reportLogDeltas(b, diffStorageStats(before, readStorageStats(fs), 0, 0))
}

// BenchmarkLogLoad измеряет декодирование и копирование L записей
// из памяти через LoadLog. Хранилище открывается до начала замера.
func BenchmarkLogLoad(b *testing.B) {
	for _, length := range []int{128, 1280, 4096} {
		b.Run(fmt.Sprintf("L%d", length), func(b *testing.B) {
			fs := NewFileStorage(b.TempDir())
			fs.RewriteLog(newLogBenchBatch(length).fill(0, 0))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				loaded, err := fs.LoadLog()
				if err != nil {
					b.Fatalf("LoadLog: %v", err)
				}
				if len(loaded) != length {
					b.Fatalf("LoadLog вернул %d записей, ожидалось %d", len(loaded), length)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(length), "entries/op")
		})
	}
}

// storageStats содержит число записей через Set и суммарное время
// синхронизации файлов и каталога в наносекундах.
type storageStats struct {
	Writes     int
	FileSyncNs int64
	DirSyncNs  int64
}

// readStorageStats читает накопленные счётчики хранилища.
func readStorageStats(fs *FileStorage) storageStats {
	writes, fileSync, dirSync := fs.PersistenceStats()
	return storageStats{Writes: writes, FileSyncNs: fileSync, DirSyncNs: dirSync}
}

// diffStorageStats объединяет прирост счётчика записей через Set
// с числом пакетов и объёмом данных, записанных в журнал за время замера.
func diffStorageStats(before, after storageStats, batches, written uint64) benchLogDeltas {
	return benchLogDeltas{
		Batches:      batches,
		Bytes:        written,
		ScalarWrites: int64(after.Writes - before.Writes),
	}
}
