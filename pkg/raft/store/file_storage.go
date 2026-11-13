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

// FileStorage хранит прикладные ключи в отдельных файлах <key>.dat.
// В атомарном режиме журнал и постоянные метаданные Raft находятся
// в едином log.dat; отдельные записи этих метаданных запрещены.
// Прежний режим сохраняет пофайловую атомарность ключей и журнал v3.
//
// Предпосылка: ключи, передаваемые в Set, должны быть filesystem-safe.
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
	// _dataFileSuffix — суффикс файла данных: каждый ключ Storage
	// хранится в файле <ключ>.dat; часть формата имён файлов на диске.
	_dataFileSuffix = ".dat"

	// _tmpFileSuffix — суффикс временного файла атомарной записи
	// (запись, fsync, переименование). Значение совпадает с суффиксом
	// временных директорий хранилища снимков (_tmpSuffix), но это разные
	// форматы: константы не связываются, правка одного формата не
	// должна менять другой.
	_tmpFileSuffix = ".tmp"

	// _headerSize — размер заголовка кадра версии 1: magic 8 Б,
	// version 2 Б, reserved 2 Б, длина payload 8 Б, контрольная сумма 4 Б.
	_headerSize = 24

	// _formatVersion — версия кадра. Version 1 покрывает алгоритм
	// CRC-32C: смена алгоритма контрольной суммы без version=2
	// недопустима.
	_formatVersion uint16 = 1

	// _logKey — зарезервированный ключ журнала. В режиме L3 журнал читается
	// и пишется только операциями LogStorage: прямой Set завершается
	// немедленно, Get возвращает отсутствие.
	_logKey = "log"

	// _logFileName — имя файла журнала в каталоге данных.
	_logFileName = _logKey + _dataFileSuffix
)

// _magic — сигнатура кадра: байты ASCII "RAFTPST" и завершающий 0x00.
var _magic = [8]byte{'R', 'A', 'F', 'T', 'P', 'S', 'T', 0x00}

// _crc32c — таблица контрольной суммы Кастаньоли. Стандартная библиотека
// предвычисляет её для стандартных полиномов, поэтому обращение к таблице
// не аллоцирует.
var _crc32c = crc32.MakeTable(crc32.Castagnoli)

// readFile — дескриптор файла, из которого загрузчик читает кадр.
type readFile interface {
	ReadAt(b []byte, off int64) (int, error)
}

// writeAtFile — дескриптор временного файла, в который идёт запись кадра.
type writeAtFile interface {
	WriteAt(b []byte, off int64) (int, error)
}

// NewFileStorage создаёт FileStorage в указанной директории, создавая её
// при необходимости и загружая существующие .dat-файлы в in-memory кэш.
//
// Загрузка выполняется по принципу «проверить всё»: любой файл данных,
// который не является корректным скалярным кадром v1 либо журналом v3/v4 (старый формат,
// смешанный набор, обрезанный, повреждённый файл, не-регулярная запись
// или симлинк с суффиксом .dat), приводит к отказу старта процесса через
// log.Fatalf, а не к молчаливому пропуску. Повреждённый набор не
// становится пустой базой, автоматической конвертации нет. Каталоги с
// суффиксом .dat пропускаются; временные файлы с суффиксом .tmp не
// считаются зафиксированными данными. В v4 четыре архивных скалярных файла
// игнорируются: единственный источник метаданных — журнал.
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

// newFileStorage собирает хранилище с заданными наборами функций ввода-вывода,
// не создавая каталог и не выполняя загрузку. Неэкспортируемый конструктор пакета:
// тесты передают через него собственные реализации файловых операций, не подменяя пакетные
// переменные-функции, которые разделялись бы всеми экземплярами.
func newFileStorage(dir string, write writeSeam, read readSeam) *FileStorage {
	return &FileStorage{
		dir:   dir,
		data:  make(map[string][]byte),
		write: write,
		read:  read,
	}
}

// Set атомарно сохраняет value для key на диск и обновляет in-memory кэш.
// При ошибке ФС процесс завершается через log.Fatalf, поэтому наблюдения
// прибавляются только на полностью успешном пути: неизменный Set и
// прерванная операция не увеличивают ни счётчик записей, ни суммы
// длительностей синхронизации.
//
// Инвариант: после возврата Set на диске долговечно лежит value, а кэш хранит
// собственную копию, побайтово равную value, независимо от последующих изменений
// среза вызывающим. Ввод-вывод пропускается ровно тогда, когда на диске уже
// лежит это значение: ключ есть в кэше и закэшированная копия побайтово равна
// value. Пропуск долговечности не ослабляет — требуемое значение уже на диске.
//
// На изменённый ключ пишутся заголовок кадра и payload; файл и каталог
// синхронизируются по разу.
//
// Длительности замеряются монотонными часами непосредственно вокруг
// синхронизации файла и вызова syncDir; сумма syncDir включает открытие и
// закрытие каталога внутри помощника, то есть это длительность вызова, а не
// чистого системного вызова.
//
//nolint:gocritic // log.Fatalf завершает процесс: отложенное снятие на пути ошибки не наблюдаемо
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

// setLocked выполняет полный цикл ключа под fs.mu для значения, заведомо
// отличающегося от закэшированного: запись заголовка и payload во временный
// файл, обе синхронизации, переименование и обновление кэша с метриками.
// Возвращает ошибку для тестов; публичный Set превращает её в отказ
// процесса. Требует удержания fs.mu.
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

// buildHeader заполняет буфер заголовка fs.hdr для value: magic, version,
// reserved, длину payload и контрольную сумму CRC-32C. Требует удержания
// fs.mu; срез fs.hdr действителен только в пределах одного изменённого Set.
func (fs *FileStorage) buildHeader(value []byte) {
	copy(fs.hdr[:8], _magic[:])
	binary.BigEndian.PutUint16(fs.hdr[8:10], _formatVersion)
	binary.BigEndian.PutUint16(fs.hdr[10:12], 0)
	binary.BigEndian.PutUint64(fs.hdr[12:20], uint64(len(value)))
	binary.BigEndian.PutUint32(fs.hdr[20:24], crc32.Checksum(value, _crc32c))
}

// Get возвращает значение key из in-memory кэша. Для зарезервированного
// ключа журнала возвращает отсутствие: журнал читают через LoadLog.
//
// Возвращается защитная копия: вызывающий может изменять полученный срез,
// не затрагивая ни кэш, ни содержимое диска.
//
//nolint:gocritic // log.Fatalf завершает процесс до возврата.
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

// HasData возвращает true, если в хранилище есть хотя бы один .dat-файл
// либо был выполнен хотя бы один Set.
func (fs *FileStorage) HasData() bool {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.hasData
}

// WriteCount возвращает число фактически выполненных записей на диск.
// Служебный счётчик наблюдаемости для тестов и бенчмарков пакета: вызовы Set,
// пропущенные из-за совпадения значения с закэшированным, в него не входят.
func (fs *FileStorage) WriteCount() int {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.writes
}

// PersistenceStats возвращает согласованный диагностический снимок под одним
// захватом fs.mu: существующее число фактически завершённых записей ключей и
// суммы длительностей успешно завершённых синхронизаций файла и каталога в
// наносекундах. Это дополнительная диагностическая возможность конкретной
// реализации: интерфейс Storage метода не требует, а WriteCount сохраняет
// прежнюю семантику и служит источником значения writes.
func (fs *FileStorage) PersistenceStats() (writes int, fileSyncNS, dirSyncNS int64) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.writes, fs.fileSyncNS, fs.dirSyncNS
}

// loadAll проверяет все .dat-файлы каталога и загружает их в in-memory кэш.
// Вызывается один раз в конструкторе. Любая несовместимость или
// повреждение — ошибка: старый, смешанный или повреждённый набор не
// становится пустой базой. Каталоги с суффиксом .dat пропускаются, а
// не-регулярные файлы и симлинки отвергаются до открытия: открытие FIFO
// без писателя заблокировало бы старт навсегда. Не-дат-файлы (включая
// .tmp) не считаются зафиксированными данными и не читаются.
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

// loadFile валидирует кадр одного .dat-файла и помещает payload в кэш.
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

// readFrame читает и проверяет кадр открытого файла размером size. Порядок
// проверок до выделения памяти под payload: заголовок, magic/version/
// reserved, равенство длины размеру файла и предел платформы, и только
// затем чтение payload и сверка контрольной суммы. Повреждённое поле длины
// даёт диагностический отказ, а не гигантское выделение.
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

// loadLogFile проверяет и загружает файл журнала версии 3 или 4: заголовок файла
// и кадры пакетов целиком. Для v4 также проверяются Data и согласованность
// метаданных; для v3 Data проверяет LoadLog. Незавершённый
// последний пакет после целой базы отбрасывается и запоминается для
// нормализации перед следующей записью; повреждение любого целого пакета
// или базы — ошибка старта.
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

// StoreLogEntries реализует LogStorage: атомарная замена сохранённого
// суффикса журнала от абсолютного fromIndex. Обычное добавление дописывает
// один пакет в конец уже опубликованного файла; конфликт и усечение
// собирают новый файл атомарной заменой. Ошибка валидации, кодирования или
// ввода-вывода завершает процесс: успешный возврат при незакреплённых
// данных запрещён.
//
//nolint:gocritic // log.Fatalf завершает процесс: отложенное снятие на пути ошибки не наблюдаемо
func (fs *FileStorage) StoreLogEntries(fromIndex int, entries []contract.LogEntry) contract.LogWriteResult {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	result, err := fs.storeLogEntriesLocked(fromIndex, entries)
	if err != nil {
		log.Fatalf("FileStorage.StoreLogEntries: %v", err)
	}
	return result
}

// RewriteLog реализует LogStorage: полная замена журнала, включая создание
// пустого, атомарной публикацией нового файла. Ошибка завершает процесс.
//
//nolint:gocritic // log.Fatalf завершает процесс: отложенное снятие на пути ошибки не наблюдаемо
func (fs *FileStorage) RewriteLog(entries []contract.LogEntry) contract.LogWriteResult {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	result, err := fs.rewriteLogLocked(entries)
	if err != nil {
		log.Fatalf("FileStorage.RewriteLog: %v", err)
	}
	return result
}

// LoadLog реализует LogStorage: возвращает независимый граф сохранённых
// записей. Отсутствующий журнал даёт ErrLogNotFound; незавершённый хвост
// уже отброшен при загрузке, а сам файл здесь не изменяется. Ошибка
// декодирования Data возвращается вызывающему.
func (fs *FileStorage) LoadLog() ([]contract.LogEntry, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return fs.loadLogLocked()
}

// applyLogCache обновляет кэш после успешной записи. Вызов допустим только
// на полностью успешном пути: при ошибке кэш остаётся соответствующим
// последнему опубликованному состоянию файла.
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

// loadLogLocked возвращает независимый граф записей из кэша. Требует
// удержания fs.mu.
func (fs *FileStorage) loadLogLocked() ([]contract.LogEntry, error) {
	if !fs.journal.exists {
		return nil, contract.ErrLogNotFound
	}
	return decodeCachedEntries(fs.journal.entries)
}

// appendJournalLocked дописывает один пакет в конец опубликованного журнала:
// открытие, проверка размера против принятого конца, позиционная запись,
// синхронизация файла и закрытие. Кэш обновляется только после успеха.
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

// rewriteJournalLocked публикует новый файл журнала атомарной заменой:
// временный файл с заголовком и одним пакетом, синхронизация, закрытие,
// переименование и синхронизация каталога. Кэш принимает переданное
// представление только после успеха. Требует удержания fs.mu.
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
