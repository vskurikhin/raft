package store

import (
	"bufio"
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"log"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

const (
	_snapshotsSubdir = "snapshots"
	_metaFileName    = "meta.dat"
	_stateFileName   = "state.bin"
	_tmpSuffix       = ".tmp"
)

type fileSnapshotMeta struct {
	contract.SnapshotMeta

	CRC []byte
}

// FileSnapshot хранит неизменяемые снимки в отдельных каталогах.
// За запись в каталог снимков отвечает один экземпляр хранилища.
// Его мьютекс защищает публикацию и удаление снимков. Каждый приёмник
// записывает данные под собственным мьютексом. Хранилище этот мьютекс
// не захватывает.
type FileSnapshot struct {
	mu       sync.Mutex
	path     string
	retain   int
	ops      snapshotFileOps
	managed  bool
	started  bool
	nextName int64
	reapErr  error
}

var _ contract.ManagedSnapshotStore = (*FileSnapshot)(nil)

// NewFileSnapshot создаёт хранилище. В обычном режиме Close сохраняет
// retain последних снимков; управляемый режим требует явного ReapSnapshots.
func NewFileSnapshot(base string, retain int) (*FileSnapshot, error) {
	return newFileSnapshot(base, retain, defaultSnapshotFileOps())
}

//nolint:gocritic // Копируем ops, чтобы замена функций в исходной структуре не влияла на хранилище.
func newFileSnapshot(base string, retain int, ops snapshotFileOps) (*FileSnapshot, error) {
	if retain < 1 {
		return nil, errors.New("raft: must retain at least one snapshot")
	}
	path := filepath.Join(base, _snapshotsSubdir)
	if err := ops.mkdirAll(path, 0o700); err != nil {
		return nil, fmt.Errorf("raft: snapshot path not accessible: %w", err)
	}
	// Закрепляем также существующие имена: они могли пережить предыдущий
	// сбой без синхронизации родительских каталогов.
	parents, err := storageParents(path)
	if err != nil {
		return nil, err
	}
	for _, parent := range parents {
		if err := ops.syncDir(parent); err != nil {
			return nil, fmt.Errorf("raft: sync snapshot parent: %w", err)
		}
	}
	store := &FileSnapshot{path: path, retain: retain, ops: ops}
	if err := store.testPermissions(); err != nil {
		return nil, fmt.Errorf("raft: permissions test failed: %w", err)
	}
	return store, nil
}

// EnableManagedRetention включается до первого Create.
func (f *FileSnapshot) EnableManagedRetention() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.managed {
		return nil
	}
	if f.started {
		return errors.New("raft: managed retention must be enabled before Create")
	}
	f.managed = true
	return nil
}

func snapshotName(term, index int, msec int64) string {
	return fmt.Sprintf("%d-%d-%d", term, index, msec)
}

// Create резервирует идентификатор снимка при создании временного каталога.
// Если имя занято, метод выбирает новое имя и повторяет попытку.
func (f *FileSnapshot) Create(index, term, configIndex int, configuration contract.Configuration) (contract.SnapshotSink, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for {
		stamp := max(time.Now().UnixMilli(), f.nextName)
		f.nextName = stamp + 1
		sink, err := f.createLocked(index, term, configIndex, configuration, stamp)
		if !errors.Is(err, fs.ErrExist) {
			return sink, err
		}
	}
}

// createAt создаёт приёмник с фиксированным именем для проверки коллизий.
func (f *FileSnapshot) createAt(
	index, term, configIndex int, configuration contract.Configuration,
	now time.Time,
) (contract.SnapshotSink, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.createLocked(index, term, configIndex, configuration, now.UnixMilli())
}

// Требует удержания f.mu.
func (f *FileSnapshot) createLocked(
	index, term, configIndex int, configuration contract.Configuration,
	stamp int64,
) (contract.SnapshotSink, error) {
	f.started = true
	name := snapshotName(term, index, stamp)
	if err := snapshotNameAvailable(&f.ops, filepath.Join(f.path, name)); err != nil {
		return nil, err
	}
	path := filepath.Join(f.path, name+_tmpSuffix)
	if err := f.ops.mkdir(path, 0o700); err != nil {
		return nil, err
	}
	fh, err := f.ops.create(filepath.Join(path, _stateFileName))
	if err != nil {
		return nil, errors.Join(err, f.ops.removeAll(path), f.ops.syncDir(f.path))
	}
	meta := cloneMeta(&contract.SnapshotMeta{
		Version: contract.ProtocolVersion, ID: name, Index: index, Term: term,
		ConfigIndex: configIndex, Configuration: configuration,
	})
	sink := &FileSnapshotSink{
		store: f, ops: f.ops, dir: path, meta: fileSnapshotMeta{SnapshotMeta: *meta},
		stateFile: fh, stateHash: crc32.NewIEEE(),
	}
	sink.buffered = bufio.NewWriter(io.MultiWriter(snapshotWriter{file: fh, write: sink.ops.write}, sink.stateHash))
	return sink, nil
}

func snapshotNameAvailable(ops *snapshotFileOps, path string) error {
	_, err := ops.stat(path)
	if err == nil {
		return fmt.Errorf("raft: snapshot already exists: %w", fs.ErrExist)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// List возвращает опубликованные снимки от новых к старым.
func (f *FileSnapshot) List() ([]*contract.SnapshotMeta, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	snapshots, _, err := f.getSnapshotsLocked()
	if err != nil {
		return nil, err
	}
	var metas []*contract.SnapshotMeta
	for _, meta := range snapshots {
		metas = append(metas, cloneMeta(&meta.SnapshotMeta))
	}
	return metas, nil
}

// Open проверяет размер и контрольную сумму CRC-32 файла state.bin,
// затем возвращает метаданные и поток данных снимка. Вызывающий код
// должен закрыть поток, чтобы освободить файловый дескриптор.
func (f *FileSnapshot) Open(id string) (*contract.SnapshotMeta, io.ReadCloser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if id == "" || id == "." || id == ".." || filepath.Base(id) != id || strings.HasSuffix(id, _tmpSuffix) {
		return nil, nil, errors.New("raft: invalid snapshot ID")
	}
	meta, err := f.readMeta(id)
	if err != nil {
		return nil, nil, err
	}
	fh, err := f.ops.open(filepath.Join(f.path, id, _stateFileName))
	if err != nil {
		return nil, nil, err
	}
	h := crc32.NewIEEE()
	size, err := io.Copy(h, fh)
	if err == nil && !bytes.Equal(meta.CRC, h.Sum(nil)) {
		err = errors.New("raft: snapshot CRC mismatch")
	}
	if err == nil && size != meta.Size {
		err = errors.New("raft: snapshot size mismatch")
	}
	if err == nil {
		_, err = fh.Seek(0, io.SeekStart)
	}
	if err != nil {
		return nil, nil, errors.Join(err, f.ops.closeFile(fh))
	}
	return cloneMeta(&meta.SnapshotMeta), &bufferedReadCloser{Reader: bufio.NewReader(fh), fh: fh, closeFile: f.ops.closeFile}, nil
}

func (f *FileSnapshot) testPermissions() error {
	path := filepath.Join(f.path, ".permissions-test")
	fh, err := f.ops.create(path)
	if err != nil {
		return err
	}
	return errors.Join(f.ops.closeFile(fh), f.ops.remove(path), f.ops.syncDir(f.path))
}

type snapshotCorruptMetaError struct{ error }

type snapshotMissingMetaError struct{ error }

func (e *snapshotMissingMetaError) Unwrap() error { return e.error }

// Требует удержания f.mu.
func (f *FileSnapshot) getSnapshotsLocked() ([]*fileSnapshotMeta, []string, error) {
	entries, err := f.ops.readDir(f.path)
	if err != nil {
		return nil, nil, err
	}
	var snapshots []*fileSnapshotMeta
	var incomplete []string
	for _, entry := range entries {
		if !entry.IsDir() || strings.HasSuffix(entry.Name(), _tmpSuffix) {
			continue
		}
		meta, err := f.readMeta(entry.Name())
		if err != nil {
			if _, missing := err.(*snapshotMissingMetaError); missing {
				incomplete = append(incomplete, entry.Name())
				continue
			}
			if _, corrupt := err.(*snapshotCorruptMetaError); !corrupt {
				return nil, nil, err
			}
			log.Printf("raft: skipping corrupt snapshot %s: %v", entry.Name(), err)
			continue
		}
		snapshots = append(snapshots, meta)
	}
	sort.Slice(snapshots, func(i, j int) bool { return newerSnapshot(&snapshots[i].SnapshotMeta, &snapshots[j].SnapshotMeta) })
	return snapshots, incomplete, nil
}

func (f *FileSnapshot) readMeta(id string) (*fileSnapshotMeta, error) {
	fh, err := f.ops.open(filepath.Join(f.path, id, _metaFileName))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, &snapshotMissingMetaError{err}
		}
		return nil, err
	}
	data, readErr := io.ReadAll(fh)
	var meta fileSnapshotMeta
	decodeErr := gob.NewDecoder(bytes.NewReader(data)).Decode(&meta)
	closeErr := f.ops.closeFile(fh)
	if readErr != nil || closeErr != nil {
		return nil, errors.Join(readErr, decodeErr, closeErr)
	}
	if decodeErr != nil {
		return nil, &snapshotCorruptMetaError{decodeErr}
	}
	if meta.ID != id {
		return nil, &snapshotCorruptMetaError{errors.New("raft: snapshot metadata ID mismatch")}
	}
	return &meta, nil
}

// ReapSnapshots в управляемом режиме сохраняет активный снимок и до
// retain-1 самых новых из остальных. Если activeID пуст, метод сохраняет
// до retain самых новых снимков.
//
// Если снимок с указанным activeID не найден, очистку можно повторить.
// Ошибку чтения списка снимков, удаления или синхронизации каталога
// хранилище сохраняет и возвращает при последующих вызовах.
// Для возобновления очистки нужен новый экземпляр хранилища.
func (f *FileSnapshot) ReapSnapshots(activeID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.managed {
		return errors.New("raft: managed retention is not enabled")
	}
	return f.reapLocked(activeID)
}

// Требует удержания f.mu.
func (f *FileSnapshot) reapLocked(activeID string) error {
	if f.reapErr != nil {
		return f.reapErr
	}
	snapshots, incomplete, err := f.getSnapshotsLocked()
	if err != nil {
		f.reapErr = err
		return err
	}
	keep := f.retain
	if activeID != "" {
		found := false
		for _, meta := range snapshots {
			if meta.ID == activeID {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("raft: active snapshot not found: %s", activeID)
		}
		keep--
	}
	removeIDs := incomplete
	for _, meta := range snapshots {
		if meta.ID == activeID {
			continue
		}
		if keep > 0 {
			keep--
			continue
		}
		removeIDs = append(removeIDs, meta.ID)
	}
	for _, id := range removeIDs {
		err := f.ops.removeAll(filepath.Join(f.path, id))
		f.reapErr = errors.Join(err, f.ops.syncDir(f.path))
		if f.reapErr != nil {
			log.Printf("raft: failed to reap snapshot %s: %v", id, f.reapErr)
			return f.reapErr
		}
	}
	return nil
}

type bufferedReadCloser struct {
	*bufio.Reader

	fh        snapshotFile
	closeFile func(snapshotFile) error
	once      sync.Once
	err       error
}

func (b *bufferedReadCloser) Close() error {
	b.once.Do(func() { b.err = b.closeFile(b.fh) })
	return b.err
}
