package store

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// FileStorage хранит значения прикладных ключей в отдельных файлах
// <ключ>.dat. Каждый ключ должен быть допустимым именем файла
// без разделителей пути.
//
// В версии 3 файл log.dat содержит журнал, а метаданные Raft хранятся
// в отдельных файлах. В атомарном режиме (версия 4) StoreState сохраняет
// журнал и метаданные вместе в log.dat. В обоих режимах Set записывает
// значения прикладных ключей, а LoadLog возвращает записи журнала.
type FileStorage struct {
	// Постоянное состояние и признак закрепления защищены mu.
	atomic       bool
	state        contract.PersistentState
	statePackets int
	stabilized   bool
	parents      []string

	mu      sync.Mutex
	dir     string
	data    map[string][]byte
	hasData bool
	writes  int

	// fileSyncNS и dirSyncNS — суммы длительностей успешно завершённых
	// синхронизаций файла и каталога в наносекундах. Обе величины
	// защищены fs.mu и прибавляются вместе с writes только после полного
	// успешного цикла ключа.
	fileSyncNS int64
	dirSyncNS  int64

	// write и read — наборы функций ввода-вывода для данного хранилища.
	// Заполняются конструктором и после этого не изменяются,
	// поэтому не требуют отдельной синхронизации.
	// Функции вызываются при удержании fs.mu на всём цикле ключа
	// от сравнения до обновления кэша.
	write writeSeam
	read  readSeam

	// hdr — буфер заголовка кадра. Принадлежит FileStorage, живёт в течение
	// времени жизни экземпляра. Заполняется и передаётся в writeHeader только
	// под  fs.mu. При каждом изменённом Set перезаписывается целиком.
	// Поле (не локальная переменная) — чтобы срез заголовка не выделялся в кучу.
	hdr [_headerSize]byte

	// journal — кэш представления журнала на диске: индексы, размеры записей и объём файла.
	// Заполняется при загрузке каталога, обновляется только после успешной операции.
	// Незавершённые записи в кэш не включаются. Защищено fs.mu.
	journal logCache
}

var (
	_ contract.Storage    = (*FileStorage)(nil)
	_ contract.LogStorage = (*FileStorage)(nil)
)

const (
	// _dataFileSuffix — суффикс файлов отдельных ключей и журнала.
	_dataFileSuffix = ".dat"

	// _tmpFileSuffix — суффикс временного файла до его переименования.
	// У временных каталогов снимков такой же суффикс, но их имена
	// задаёт отдельная константа _tmpSuffix.
	_tmpFileSuffix = ".tmp"

	// _headerSize — размер заголовка кадра версии 1 в байтах.
	// За сигнатурой из 8 байт следуют версия (2 байта), нулевое
	// резервное поле (2 байта), длина данных (8 байт) и контрольная
	// сумма CRC-32C данных (4 байта). Числа записаны старшим байтом
	// вперёд. Данные начинаются сразу после 24-байтового заголовка.
	_headerSize = 24

	// _formatVersion — версия кадра. Версия 1 использует контрольную
	// сумму CRC-32C: смена алгоритма без смены версии недопустима.
	_formatVersion uint16 = 1

	// _logKey — зарезервированный ключ журнала. Для этого ключа Get
	// возвращает (nil, false), а Set завершает процесс через log.Fatalf.
	_logKey = "log"

	// _logFileName — имя файла журнала в каталоге данных.
	_logFileName = _logKey + _dataFileSuffix
)

// _magic — сигнатура кадра: байты ASCII "RAFTPST" и завершающий 0x00.
var _magic = [8]byte{'R', 'A', 'F', 'T', 'P', 'S', 'T', 0x00}

// _crc32c — таблица для вычисления CRC-32C по полиному Кастаньоли.
var _crc32c = crc32.MakeTable(crc32.Castagnoli)

// readFile — дескриптор файла, который читает загрузчик:
// кадр данных или файл журнала целиком.
type readFile interface {
	ReadAt(b []byte, off int64) (int, error)
}

// writeAtFile — дескриптор для записи по смещению:
// временный файл атомарной записи или опубликованный файл журнала.
type writeAtFile interface {
	WriteAt(b []byte, off int64) (int, error)
}

// NewFileStorage открывает хранилище в каталоге dir и при необходимости
// создаёт каталог. Файлы отдельных ключей содержат кадры версии 1.
// Для log.dat поддерживаются версии 3 и 4 без автоматического перехода
// между ними. В версии 4 метаданные Raft загружаются только из журнала.
// Загрузчик пропускает подкаталоги и файлы без суффикса .dat.
// Если вместо файла данных обнаружена символическая ссылка или
// специальный файл, загрузчик возвращает ошибку.
//
// После целого базового пакета допустим неполный последний пакет.
// Хранилище загружает все предшествующие пакеты. Повреждение целого
// пакета или отсутствие целого базового пакета в log.dat приводит
// к ошибке. При ошибке создания каталога или загрузки данных
// конструктор завершает процесс через log.Fatalf.
func NewFileStorage(dir string) *FileStorage {
	parents, err := storageParents(dir)
	if err != nil {
		log.Fatalf("FileStorage: inspect directory %s: %v", dir, err)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		log.Fatalf("FileStorage: cannot create dir %s: %v", dir, err)
	}
	fs := newFileStorage(dir, defaultWriteSeam(), defaultReadSeam())
	fs.parents = parents
	if err := fs.loadAll(); err != nil {
		log.Fatalf("FileStorage: %v", err)
	}
	return fs
}

// newFileStorage собирает хранилище с заданными наборами функций
// ввода-вывода, не создавая каталог и не выполняя загрузку.
// Конструктор неэкспортируемый: тесты передают через него собственные
// реализации файловых операций для отдельного экземпляра.
func newFileStorage(dir string, write writeSeam, read readSeam) *FileStorage {
	return &FileStorage{
		dir:   dir,
		data:  make(map[string][]byte),
		write: write,
		read:  read,
	}
}

// Set атомарно сохраняет значение ключа в файле <ключ>.dat.
// Если значение совпадает с сохранённым в памяти, Set пропускает
// файловые операции. Иначе метод записывает кадр во временный файл,
// синхронизирует файл с диском, переименовывает его и синхронизирует
// каталог. После этого Set сохраняет в памяти собственную копию
// значения и обновляет счётчики.
//
// Ключ "log" зарезервирован. В атомарном режиме также запрещена
// запись метаданных Raft через Set. При нарушении этих ограничений
// или ошибке записи Set завершает процесс через log.Fatalf.
//
//nolint:gocritic // При log.Fatalf процесс завершается до отложенного вызова Unlock.
func (fs *FileStorage) Set(key string, value []byte) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if err := fs.checkLegacyWriteLocked(key); err != nil {
		log.Fatalf("FileStorage.Set: %v", err)
	}

	// Сравнение с кэшем остаётся на быстром пути без вызова помощника:
	// неизменный Set не выполняет ввода-вывода и не несёт лишней работы.
	if cached, found := fs.data[key]; found && bytes.Equal(cached, value) {
		return
	}
	if err := fs.setLocked(key, value); err != nil {
		log.Fatalf("FileStorage.Set: %v", err)
	}
}

// setLocked записывает новое значение ключа и обновляет данные
// в памяти только после успешной синхронизации файла и каталога.
// Проверку совпадения со старым значением выполняет Set.
// Требует удержания fs.mu.
func (fs *FileStorage) setLocked(key string, value []byte) error {
	if err := fs.checkLegacyWriteLocked(key); err != nil {
		return err
	}
	name := key + _dataFileSuffix
	path := filepath.Join(fs.dir, name)
	tmpPath := path + _tmpFileSuffix

	f, err := fs.write.createTmp(fs.dir, tmpPath)
	if err != nil {
		return fmt.Errorf("cannot create tmp file %s: %w", tmpPath, err)
	}
	fs.buildHeader(value)
	if err := fs.write.writeHeader(f, fs.hdr[:]); err != nil {
		_ = fs.write.closeFile(f)
		return fmt.Errorf("write header %s: %w", tmpPath, err)
	}
	if err := fs.write.writePayload(f, value); err != nil {
		_ = fs.write.closeFile(f)
		return fmt.Errorf("write payload %s: %w", tmpPath, err)
	}
	fileSyncStart := time.Now()
	if err := fs.write.syncFile(f); err != nil {
		_ = fs.write.closeFile(f)
		return fmt.Errorf("sync %s: %w", tmpPath, err)
	}
	fileSyncNS := time.Since(fileSyncStart).Nanoseconds()
	if err := fs.write.closeFile(f); err != nil {
		return fmt.Errorf("close %s: %w", tmpPath, err)
	}
	if err := fs.write.rename(fs.dir, tmpPath, path); err != nil {
		return fmt.Errorf("rename %s -> %s: %w", tmpPath, path, err)
	}

	// Синхронизация родительской директории, чтобы переименование пережило
	// аварийный сбой ОС.
	dirSyncStart := time.Now()
	if err := fs.write.syncDir(fs.dir); err != nil {
		return fmt.Errorf("sync dir %s: %w", fs.dir, err)
	}
	dirSyncNS := time.Since(dirSyncStart).Nanoseconds()

	fs.data[key] = slices.Clone(value)
	fs.hasData = true
	fs.writes++
	// Наблюдения прибавляются вместе с writes++: только успешный цикл ключа
	// даёт завершённые синхронизации файла и каталога.
	fs.fileSyncNS += fileSyncNS
	fs.dirSyncNS += dirSyncNS
	return nil
}

// buildHeader записывает в fs.hdr заголовок кадра версии 1 с длиной
// и контрольной суммой CRC-32C значения value. Следующая запись
// перезапишет буфер. Требует удержания fs.mu.
func (fs *FileStorage) buildHeader(value []byte) {
	copy(fs.hdr[:8], _magic[:])
	binary.BigEndian.PutUint16(fs.hdr[8:10], _formatVersion)
	binary.BigEndian.PutUint16(fs.hdr[10:12], 0)
	binary.BigEndian.PutUint64(fs.hdr[12:20], uint64(len(value)))
	binary.BigEndian.PutUint32(fs.hdr[20:24], crc32.Checksum(value, _crc32c))
}

// Get возвращает независимую копию значения ключа. Для отсутствующего
// ключа и ключа "log" результат равен (nil, false). Журнал читают
// через LoadLog. В атомарном режиме Get кодирует значения ключей
// метаданных Raft из текущего состояния в памяти.
//
//nolint:gocritic // При log.Fatalf процесс завершается до отложенного вызова Unlock.
func (fs *FileStorage) Get(key string) ([]byte, bool) {
	if key == _logKey {
		return nil, false
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.atomic && isStateKey(key) {
		value, err := stateScalar(fs.state, key)
		if err != nil {
			log.Fatalf("FileStorage.Get: %v", err)
		}
		return value, true
	}
	v, ok := fs.data[key]
	if !ok {
		return nil, false
	}
	return slices.Clone(v), true
}

// HasData возвращает true, если сохранён хотя бы один ключ
// или создан журнал, в том числе пустой.
func (fs *FileStorage) HasData() bool {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.hasData
}

// WriteCount возвращает число успешных записей на диск через Set
// с момента открытия хранилища. Повторные вызовы с тем же значением
// и записи журнала в счётчик не входят.
func (fs *FileStorage) WriteCount() int {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.writes
}

// PersistenceStats возвращает число успешных записей через Set
// и суммарное время синхронизации с диском отдельно для файлов
// и каталога. Время измеряется монотонными часами в наносекундах.
// Для каталога учитываются также открытие и закрытие. Все три
// показателя считываются под одной блокировкой.
func (fs *FileStorage) PersistenceStats() (writes int, fileSyncNS, dirSyncNS int64) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.writes, fs.fileSyncNS, fs.dirSyncNS
}

// loadAll сначала загружает log.dat, если он есть. Для журнала версии 4
// метод пропускает отдельные файлы ключей currentTerm, votedFor,
// lastSnapshotIndex и lastSnapshotTerm.
//
// Метод пропускает каталоги и файлы без суффикса .dat, включая временные
// файлы .tmp. Для остальных записей проверяет тип до открытия и отклоняет
// символические ссылки и специальные файлы. Так загрузчик избегает
// блокировки при открытии именованного канала без отправителя.
func (fs *FileStorage) loadAll() error {
	entries, err := fs.read.readDir(fs.dir)
	if err != nil {
		return fmt.Errorf("read dir %s: %w", fs.dir, err)
	}
	for i := range entries {
		if entries[i].name == _logFileName {
			entries[0], entries[i] = entries[i], entries[0]
			break
		}
	}
	for _, e := range entries {
		if fs.atomic && isStateKey(strings.TrimSuffix(e.name, _dataFileSuffix)) && strings.HasSuffix(e.name, _dataFileSuffix) {
			continue
		}
		if !strings.HasSuffix(e.name, _dataFileSuffix) {
			continue
		}
		// Каталог с суффиксом .dat — пропуск: Storage не создаёт
		// подкаталогов данных.
		if e.typ == entryDir {
			continue
		}
		// Тип проверяется до открытия. DirEntry.Type на части файловых
		// систем не заполняется, поэтому авторитетной считается проверка
		// Lstat: симлинк, FIFO, сокет и устройство отвергаются, а не
		// открываются.
		typ, err := fs.read.lstat(fs.dir, e.name)
		if err != nil {
			return fmt.Errorf("%s: stat: %w", filepath.Join(fs.dir, e.name), err)
		}
		if typ != entryRegular {
			return fmt.Errorf("%s: %s, startup refused: Storage does not create such names",
				filepath.Join(fs.dir, e.name), typ)
		}
		// Файл журнала имеет собственную роль и пакетный формат;
		// скалярные ключи остаются на кадре версии 1.
		if e.name == _logFileName {
			if err := fs.loadLogFile(e.name); err != nil {
				return err
			}
			continue
		}
		if err := fs.loadFile(e.name); err != nil {
			return err
		}
	}
	return nil
}

// loadFile проверяет кадр и после успешного закрытия файла сохраняет
// значение ключа в памяти.
func (fs *FileStorage) loadFile(name string) error {
	path := filepath.Join(fs.dir, name)
	f, size, err := fs.read.openRegular(fs.dir, name)
	if err != nil {
		return fmt.Errorf("%s: open: %w", path, err)
	}
	payload, err := fs.readFrame(f, size, path)
	if err != nil {
		_ = fs.read.closeRead(f)
		return err
	}
	if err := fs.read.closeRead(f); err != nil {
		return fmt.Errorf("%s: close: %w", path, err)
	}
	fs.data[strings.TrimSuffix(name, _dataFileSuffix)] = payload
	fs.hasData = true
	return nil
}

// readFrame проверяет сигнатуру, версию и нулевое резервное поле
// заголовка. До выделения памяти метод сверяет длину данных с размером
// файла за вычетом 24 байт заголовка. Проверка длины на превышение
// math.MaxInt предотвращает переполнение int на 32-разрядных системах.
// Затем метод читает данные и сверяет их контрольную сумму CRC-32C.
func (fs *FileStorage) readFrame(f readFile, size int64, path string) ([]byte, error) {
	var hdr [_headerSize]byte
	n, err := f.ReadAt(hdr[:], 0)
	// Короткое чтение заголовка — усечение кадра независимо от ошибки.
	if n < len(hdr) {
		if err == nil {
			err = io.ErrUnexpectedEOF
		}
		return nil, fmt.Errorf("%s: truncated header: %d of %d bytes: %w", path, n, len(hdr), err)
	}
	if err != nil {
		return nil, fmt.Errorf("%s: read header: %w", path, err)
	}
	if !bytes.Equal(hdr[:8], _magic[:]) {
		return nil, fmt.Errorf("%s: invalid frame signature", path)
	}
	if v := binary.BigEndian.Uint16(hdr[8:10]); v != _formatVersion {
		return nil, fmt.Errorf("%s: unsupported frame version %d", path, v)
	}
	if r := binary.BigEndian.Uint16(hdr[10:12]); r != 0 {
		return nil, fmt.Errorf("%s: non-zero reserved field %d", path, r)
	}
	length := binary.BigEndian.Uint64(hdr[12:20])
	if size < _headerSize || length != uint64(size-_headerSize) {
		return nil, fmt.Errorf("%s: frame length %d does not match file size %d", path, length, size)
	}
	if length > uint64(math.MaxInt) {
		return nil, fmt.Errorf("%s: frame length %d exceeds platform limit", path, length)
	}
	want := binary.BigEndian.Uint32(hdr[20:24])
	payload, err := fs.read.readAll(f, int(length))
	if err != nil {
		return nil, fmt.Errorf("%s: read payload: %w", path, err)
	}
	if got := crc32.Checksum(payload, _crc32c); got != want {
		return nil, fmt.Errorf("%s: checksum mismatch: got %d, want %d", path, got, want)
	}
	return payload, nil
}

// loadLogFile проверяет заголовок журнала и целостность пакетов.
// В версии 3 поле Data декодируется при вызове LoadLog. В версии 4
// загрузчик сразу проверяет Data и согласованность метаданных Raft
// с записями журнала.
//
// Неполный последний пакет после целого базового пакета пропускается.
// Сам файл при загрузке не меняется. В версии 3 StoreLogEntries удаляет
// неполный пакет перед записью. В версии 4 первый вызов LoadState
// или StoreState переписывает журнал без неполного пакета.
func (fs *FileStorage) loadLogFile(name string) error {
	path := filepath.Join(fs.dir, name)
	f, size, err := fs.read.openRegular(fs.dir, name)
	if err != nil {
		return fmt.Errorf("%s: open: %w", path, err)
	}
	raw, err := fs.read.readWhole(f, size)
	if err != nil {
		_ = fs.read.closeRead(f)
		return fmt.Errorf("%s: read: %w", path, err)
	}
	if err := fs.read.closeRead(f); err != nil {
		return fmt.Errorf("%s: close: %w", path, err)
	}
	if len(raw) >= 10 && binary.BigEndian.Uint16(raw[8:10]) == 4 {
		scan, err := scanAtomicFile(raw)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		fs.atomic = true
		fs.state = scan.state
		fs.statePackets = scan.states
		fs.journal = logCache{exists: true, entries: scan.entries, validEnd: scan.validEnd, tail: scan.tail}
		fs.hasData = true
		return nil
	}
	scan, err := scanLogFile(raw)
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	entries := make([]encodedLogEntry, len(scan.entries))
	for i := range scan.entries {
		entry := &scan.entries[i]
		entries[i] = encodedLogEntry{
			index: entry.index,
			term:  entry.term,
			typ:   entry.typ,
			data:  slices.Clone(entry.data),
		}
	}
	fs.journal = logCache{exists: true, entries: entries, validEnd: scan.validEnd, tail: scan.tail}
	fs.hasData = true
	return nil
}

// StoreLogEntries заменяет суффикс журнала версии 3 с абсолютного
// индекса fromIndex включительно. При добавлении метод дописывает один пакет.
// При конфликте или усечении он атомарно заменяет файл журнала.
// Если записи совпадают, метод пропускает замену. Удаление неполного
// последнего пакета учитывается как отдельная операция записи.
//
// В атомарном режиме журнал изменяют через StoreState. Вызов
// StoreLogEntries в этом режиме завершает процесс через log.Fatalf.
// Так же обрабатываются ошибки проверки, кодирования и записи.
//
//nolint:gocritic // При log.Fatalf процесс завершается до отложенного вызова Unlock.
func (fs *FileStorage) StoreLogEntries(fromIndex int, entries []contract.LogEntry) contract.LogWriteResult {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	result, err := fs.storeLogEntriesLocked(fromIndex, entries)
	if err != nil {
		log.Fatalf("FileStorage.StoreLogEntries: %v", err)
	}
	return result
}

// RewriteLog создаёт или целиком заменяет журнал версии 3, в том числе
// пустой, атомарно переименовывая временный файл. В атомарном режиме
// журнал изменяют через StoreState. При вызове RewriteLog в этом режиме
// или при ошибке записи процесс завершается через log.Fatalf.
//
//nolint:gocritic // При log.Fatalf процесс завершается до отложенного вызова Unlock.
func (fs *FileStorage) RewriteLog(entries []contract.LogEntry) contract.LogWriteResult {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	result, err := fs.rewriteLogLocked(entries)
	if err != nil {
		log.Fatalf("FileStorage.RewriteLog: %v", err)
	}
	return result
}

// LoadLog возвращает независимую копию записей журнала и их данных.
// Если журнал ещё не создан, метод возвращает ErrLogNotFound.
// Неполный последний пакет исключён при загрузке. LoadLog оставляет
// файл без изменений и возвращает ошибку, если не удалось декодировать Data.
func (fs *FileStorage) LoadLog() ([]contract.LogEntry, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.loadLogLocked()
}

// applyLogCache обновляет записи в памяти и границу журнала после
// успешной замены файла. Если после переименования не удалось
// синхронизировать каталог, на диске уже может быть виден новый файл,
// а в памяти остаются прежние записи.
func (fs *FileStorage) applyLogCache(entries []encodedLogEntry, validEnd int) {
	fs.journal = logCache{exists: true, entries: entries, validEnd: validEnd}
	fs.hasData = true
}

// storeLogEntriesLocked выполняет замену суффикса под fs.mu. Требует
// удержания fs.mu; публичный StoreLogEntries превращает ошибку в отказ
// процесса. Нормализация незавершённого хвоста выполняется до проверки
// размера файла: до неё превышение validEnd законно.
func (fs *FileStorage) storeLogEntriesLocked(fromIndex int, entries []contract.LogEntry) (contract.LogWriteResult, error) {
	if fs.atomic {
		return contract.LogWriteResult{}, errAtomicWrite
	}
	var result contract.LogWriteResult

	if fs.journal.tail {
		written, err := fs.normalizeLogLocked()
		if err != nil {
			return contract.LogWriteResult{}, err
		}
		result.BytesWritten += uint64(written)
		result.Writes++
	}

	if !fs.journal.exists {
		return contract.LogWriteResult{}, errLogMissing
	}

	encoded, err := encodeLogEntries(entries)
	if err != nil {
		return contract.LogWriteResult{}, err
	}
	if err := checkStoreRange(&fs.journal, fromIndex, encoded); err != nil {
		return contract.LogWriteResult{}, err
	}

	// Логический no-op: пустой журнал с пустым набором либо позиция строго
	// за последней записью. Ввода-вывода нет; нормализация хвоста, если она
	// была, уже учтена выше.
	if len(encoded) == 0 && (len(fs.journal.entries) == 0 || fromIndex == fs.journal.lastIndex()+1) {
		return result, nil
	}

	// Обычное добавление: позиция за последней записью непустого журнала
	// либо непустая вставка в существующий пустой журнал.
	if len(fs.journal.entries) == 0 || fromIndex == fs.journal.lastIndex()+1 {
		written, err := fs.appendJournalLocked(encoded)
		if err != nil {
			return contract.LogWriteResult{}, err
		}
		result.BytesWritten += uint64(written)
		result.Writes++
		return result, nil
	}

	// Конфликт либо чистое усечение: сохраняемый префикс и новые записи
	// собираются в один пакет одной атомарной заменой файла. Совпадающий
	// по байтам суффикс изменением не считается и ввода-вывода не делает.
	keep := fromIndex - fs.journal.firstIndex()
	if encodedSuffixEqual(fs.journal.entries, keep, encoded) {
		return result, nil
	}
	combined := make([]encodedLogEntry, 0, keep+len(encoded))
	combined = append(combined, fs.journal.entries[:keep]...)
	combined = append(combined, encoded...)
	written, err := fs.rewriteJournalLocked(combined)
	if err != nil {
		return contract.LogWriteResult{}, err
	}
	result.BytesWritten += uint64(written)
	result.Writes++
	return result, nil
}

// rewriteLogLocked выполняет полную замену журнала под fs.mu. Требует
// удержания fs.mu; публичный RewriteLog превращает ошибку в отказ процесса.
func (fs *FileStorage) rewriteLogLocked(entries []contract.LogEntry) (contract.LogWriteResult, error) {
	if fs.atomic {
		return contract.LogWriteResult{}, errAtomicWrite
	}
	encoded, err := encodeLogEntries(entries)
	if err != nil {
		return contract.LogWriteResult{}, err
	}
	written, err := fs.rewriteJournalLocked(encoded)
	if err != nil {
		return contract.LogWriteResult{}, err
	}
	return contract.LogWriteResult{BytesWritten: uint64(written), Writes: 1}, nil
}

// loadLogLocked декодирует сохранённые в памяти записи и возвращает
// их независимую копию. Требует удержания fs.mu.
func (fs *FileStorage) loadLogLocked() ([]contract.LogEntry, error) {
	if !fs.journal.exists {
		return nil, contract.ErrLogNotFound
	}
	return decodeCachedEntries(fs.journal.entries)
}

// appendJournalLocked сверяет размер файла с fs.journal.validEnd,
// дописывает один пакет в конец журнала и синхронизирует файл с диском.
// Записи в памяти обновляются после успешного закрытия файла.
// Требует удержания fs.mu.
func (fs *FileStorage) appendJournalLocked(encoded []encodedLogEntry) (int, error) {
	packet := encodeLogBatchEncoded(encoded)
	path := filepath.Join(fs.dir, _logFileName)

	f, size, err := fs.write.openLog(fs.dir, _logFileName)
	if err != nil {
		return 0, fmt.Errorf("open log %s: %w", path, err)
	}
	if int(size) != fs.journal.validEnd {
		_ = fs.write.closeFile(f)
		return 0, fmt.Errorf("log %s size is %d, want %d: external modification detected",
			path, size, fs.journal.validEnd)
	}
	if err := fs.write.writeLog(f, packet, int64(fs.journal.validEnd)); err != nil {
		_ = fs.write.closeFile(f)
		return 0, fmt.Errorf("write batch %s: %w", path, err)
	}
	if err := fs.write.syncFile(f); err != nil {
		_ = fs.write.closeFile(f)
		return 0, fmt.Errorf("sync %s: %w", path, err)
	}
	if err := fs.write.closeFile(f); err != nil {
		return 0, fmt.Errorf("close %s: %w", path, err)
	}

	fs.journal.entries = append(fs.journal.entries, encoded...)
	fs.journal.validEnd += len(packet)
	return len(packet), nil
}

// rewriteJournalLocked записывает заголовок и один пакет во временный
// файл, синхронизирует его с диском и закрывает. Затем заменяет журнал
// переименованием и синхронизирует каталог. Только после этого метод
// обновляет записи в памяти. Требует удержания fs.mu.
func (fs *FileStorage) rewriteJournalLocked(encoded []encodedLogEntry) (int, error) {
	path := filepath.Join(fs.dir, _logFileName)
	tmpPath := path + _tmpFileSuffix

	f, err := fs.write.createTmp(fs.dir, tmpPath)
	if err != nil {
		return 0, fmt.Errorf("cannot create tmp file %s: %w", tmpPath, err)
	}
	header := encodeLogFileHeader()
	if err := fs.write.writeHeader(f, header[:]); err != nil {
		_ = fs.write.closeFile(f)
		return 0, fmt.Errorf("write header %s: %w", tmpPath, err)
	}
	packet := encodeLogBatchEncoded(encoded)
	if err := fs.write.writePayload(f, packet); err != nil {
		_ = fs.write.closeFile(f)
		return 0, fmt.Errorf("write payload %s: %w", tmpPath, err)
	}
	if err := fs.write.syncFile(f); err != nil {
		_ = fs.write.closeFile(f)
		return 0, fmt.Errorf("sync %s: %w", tmpPath, err)
	}
	if err := fs.write.closeFile(f); err != nil {
		return 0, fmt.Errorf("close %s: %w", tmpPath, err)
	}
	if err := fs.write.rename(fs.dir, tmpPath, path); err != nil {
		return 0, fmt.Errorf("rename %s -> %s: %w", tmpPath, path, err)
	}
	if err := fs.write.syncDir(fs.dir); err != nil {
		return 0, fmt.Errorf("sync dir %s: %w", fs.dir, err)
	}

	fs.applyLogCache(encoded, len(header)+len(packet))
	return fs.journal.validEnd, nil
}

// normalizeLogLocked нормализует незавершённый хвост однократной атомарной заменой принятого журнала.
// Вызывается до новой записи и учитывается в её результате. Требует удержания fs.mu.
func (fs *FileStorage) normalizeLogLocked() (int, error) {
	return fs.rewriteJournalLocked(fs.journal.entries)
}
