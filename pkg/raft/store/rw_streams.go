package store

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// entryType — тип записи каталога данных, определяемый загрузчиком до
// открытия файла.
type entryType int

// entry хранит имя и тип записи каталога. Для символической ссылки
// указывается тип самой ссылки.
type entry struct {
	name string
	typ  entryType
}

const (
	// entryRegular обозначает обычный файл. Только такие файлы загрузчик
	// открывает для чтения данных.
	entryRegular entryType = iota

	// entryDir — каталог: при загрузке пропускается.
	entryDir

	// entrySymlink обозначает символическую ссылку. Если проверка типа
	// файла данных выявляет ссылку, загрузчик возвращает ошибку до открытия.
	entrySymlink

	// entryOther обозначает именованный канал, сокет, устройство или другой
	// специальный файл. Загрузчик отклоняет их до открытия, поскольку открытие
	// именованного канала для чтения может заблокировать загрузку.
	entryOther
)

// String возвращает название типа записи для сообщения об ошибке загрузки.
func (t entryType) String() string {
	switch t {
	case entryRegular:
		return "regular file"
	case entryDir:
		return "directory"
	case entrySymlink:
		return "symbolic link"
	default:
		return "non-regular file"
	}
}

// writeSeam объединяет подменяемые операции записи отдельных ключей
// и журнала. Каждый экземпляр FileStorage получает свой набор функций
// при создании. Методы записи хранилища вызывают их под блокировкой fs.mu.
//
// createTmp и rename получают готовые пути. Отдельный параметр dir
// позволяет различать хранилища в тестах. Для openLog каталог и имя
// файла передаются отдельно.
type writeSeam struct {
	createTmp    func(dir, name string) (writeAtFile, error)
	writeHeader  func(f writeAtFile, h []byte) error
	writePayload func(f writeAtFile, p []byte) error
	syncFile     func(f writeAtFile) error
	closeFile    func(f writeAtFile) error
	rename       func(dir, from, to string) error
	syncDir      func(dir string) error

	// openLog и writeLog — операции обычного добавления пакета в конец уже
	// опубликованного журнала. Открытие отдаёт дескриптор и текущий размер
	// файла; запись идёт по смещению конца принятого журнала. Отдельные
	// операции от записи скалярного ключа позволяют проверить матрицу
	// отказов обычного добавления (открытие, короткая запись, синхронизация,
	// закрытие) без подмены пакетных функций.
	openLog  func(dir, name string) (writeAtFile, int64, error)
	writeLog func(f writeAtFile, b []byte, off int64) error
}

// readSeam объединяет подменяемые операции чтения каталога, файлов ключей
// и журнала для одного экземпляра FileStorage. При создании хранилища
// loadAll читает данные без блокировки fs.mu до передачи экземпляра
// вызывающему коду.
type readSeam struct {
	readDir     func(dir string) ([]entry, error)
	lstat       func(dir, name string) (entryType, error)
	openRegular func(dir, name string) (f readFile, size int64, err error)
	readAll     func(f readFile, n int) ([]byte, error)
	readWhole   func(f readFile, size int64) ([]byte, error)
	closeRead   func(f readFile) error
}

// defaultWriteSeam возвращает функции записи, использующие пакет os.
func defaultWriteSeam() writeSeam {
	return writeSeam{
		createTmp:    createTmpFile,
		writeHeader:  writeHeaderAt,
		writePayload: writePayloadAt,
		syncFile:     syncFileHandle,
		closeFile:    closeFileHandle,
		rename:       renameFile,
		syncDir:      syncStorageDir,
		openLog:      openLogFile,
		writeLog:     writeLogAt,
	}
}

// defaultReadSeam возвращает функции чтения, использующие пакет os.
func defaultReadSeam() readSeam {
	return readSeam{
		readDir:     readDirEntries,
		lstat:       lstatEntryType,
		openRegular: openRegularFile,
		readAll:     readAllAt,
		readWhole:   readWholeAt,
		closeRead:   closeReadFile,
	}
}

// createTmpFile создаёт временный файл по полному пути name. Каталог dir
// не используется: путь уже собран вызывающим.
func createTmpFile(_, name string) (writeAtFile, error) {
	return os.Create(name)
}

// writeHeaderAt пишет заголовок кадра по смещению 0. Короткая запись —
// ошибка.
func writeHeaderAt(f writeAtFile, h []byte) error {
	return writeAllAt(f, h, 0)
}

// writePayloadAt записывает данные кадра сразу за заголовком.
// Неполная запись приводит к ошибке.
func writePayloadAt(f writeAtFile, p []byte) error {
	return writeAllAt(f, p, _headerSize)
}

// writeAllAt записывает данные по смещению off и возвращает ошибку,
// если WriteAt записал только часть данных.
func writeAllAt(f writeAtFile, b []byte, off int64) error {
	n, err := f.WriteAt(b, off)
	if err != nil {
		return err
	}
	if n < len(b) {
		return fmt.Errorf("short write: %d of %d bytes", n, len(b))
	}
	return nil
}

// syncFileHandle синхронизирует дескриптор, приводя его к *os.File.
func syncFileHandle(f writeAtFile) error {
	file, ok := f.(*os.File)
	if !ok {
		return fmt.Errorf("sync: unexpected handle type %T", f)
	}
	return file.Sync()
}

// closeFileHandle закрывает дескриптор, приводя его к *os.File.
func closeFileHandle(f writeAtFile) error {
	file, ok := f.(*os.File)
	if !ok {
		return fmt.Errorf("close: unexpected handle type %T", f)
	}
	return file.Close()
}

// renameFile переименовывает файл по полным путям from и to.
// Каталог dir не используется: пути уже собраны вызывающим.
func renameFile(_, from, to string) error {
	return os.Rename(from, to)
}

// openLogFile открывает журнал для добавления пакета и возвращает
// дескриптор и размер файла по данным Stat. Закрыть файл должен вызывающий.
func openLogFile(dir, name string) (writeAtFile, int64, error) {
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_RDWR, 0o600)
	if err != nil {
		return nil, 0, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, 0, err
	}
	return f, info.Size(), nil
}

// writeLogAt пишет пакет по смещению конца принятого журнала.
// Короткая запись — ошибка.
func writeLogAt(f writeAtFile, b []byte, off int64) error {
	return writeAllAt(f, b, off)
}

// readDirEntries возвращает имена и типы записей каталога, не переходя
// по символическим ссылкам.
func readDirEntries(dir string) ([]entry, error) {
	dirEntries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	entries := make([]entry, 0, len(dirEntries))
	for _, de := range dirEntries {
		entries = append(entries, entry{name: de.Name(), typ: entryTypeOf(de.Type())})
	}
	return entries, nil
}

// lstatEntryType определяет тип записи каталога без перехода
// по символической ссылке.
func lstatEntryType(dir, name string) (entryType, error) {
	info, err := os.Lstat(filepath.Join(dir, name))
	if err != nil {
		return entryOther, err
	}
	return entryTypeOf(info.Mode()), nil
}

// entryTypeOf переводит биты режима os.FileMode в тип записи загрузчика.
// Нулевой режим (файловые системы без сведений о типе) считается обычным
// файлом, как и у DirEntry.Type.
func entryTypeOf(mode os.FileMode) entryType {
	switch {
	case mode.IsDir():
		return entryDir
	case mode&os.ModeSymlink != 0:
		return entrySymlink
	case mode.IsRegular():
		return entryRegular
	default:
		return entryOther
	}
}

// openRegularFile открывает файл и получает его размер вызовом Stat
// для открытого дескриптора. Между проверкой типа через Lstat и вызовом
// Open по тому же пути может появиться другой файл.
func openRegularFile(dir, name string) (readFile, int64, error) {
	f, err := os.Open(filepath.Join(dir, name))
	if err != nil {
		return nil, 0, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, 0, err
	}
	return f, info.Size(), nil
}

// readAllAt читает n байт данных кадра сразу за 24-байтовым заголовком.
// Если прочитано меньше байт, функция возвращает ошибку.
func readAllAt(f readFile, n int) ([]byte, error) {
	buf := make([]byte, n)
	got, err := f.ReadAt(buf, _headerSize)
	if got < n {
		return nil, fmt.Errorf("short read: %d of %d bytes", got, n)
	}
	if err != nil {
		return nil, err
	}
	return buf, nil
}

// closeReadFile закрывает дескриптор чтения, приводя его к *os.File.
func closeReadFile(f readFile) error {
	file, ok := f.(*os.File)
	if !ok {
		return fmt.Errorf("close: unexpected handle type %T", f)
	}
	return file.Close()
}

// readWholeAt читает size байт журнала с начала файла. При отрицательном
// размере или неполном чтении функция возвращает ошибку.
func readWholeAt(f readFile, size int64) ([]byte, error) {
	if size < 0 {
		return nil, fmt.Errorf("negative log file size %d", size)
	}
	if size == 0 {
		return []byte{}, nil
	}
	buf := make([]byte, size)
	n, err := f.ReadAt(buf, 0)
	if int64(n) < size {
		if err == nil {
			err = io.ErrUnexpectedEOF
		}
		return nil, fmt.Errorf("short log read: %d of %d bytes: %w", n, size, err)
	}
	return buf, nil
}

// storageParents возвращает список абсолютных путей от каталога dir
// до корня файловой системы включительно.
func storageParents(dir string) ([]string, error) {
	path, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	var parents []string
	for {
		parents = append(parents, path)
		parent := filepath.Dir(path)
		if parent == path {
			return parents, nil
		}
		path = parent
	}
}

// syncStorageDir синхронизирует каталог и закрывает его, объединяя ошибки операций.
func syncStorageDir(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}
