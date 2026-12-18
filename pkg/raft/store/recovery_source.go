package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/gob"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// InspectRecoverySource читает из dir данные для восстановления, не изменяя
// файлы. На время проверки вызывающий должен исключить запись в хранилище.
//
// Требуется полный журнал версии 4 без оборванного последнего пакета.
// Функция проверяет конфигурации в журнале и, если выбран снимок,
// его содержимое и соответствие метаданных состоянию из журнала.
// При повторном чтении она сверяет состояние, записи журнала
// и контрольные суммы SHA-256 файлов.
func InspectRecoverySource(dir string) (contract.RecoverySet, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return contract.RecoverySet{}, err
	}
	fs := newFileStorage(dir, defaultWriteSeam(), defaultReadSeam())
	if err := fs.loadAll(); err != nil {
		return contract.RecoverySet{}, err
	}
	if !fs.atomic || !fs.journal.exists || fs.journal.tail {
		return contract.RecoverySet{}, errors.New("recovery source must contain a complete v4 log")
	}
	entries, err := decodeCachedEntries(fs.journal.entries)
	if err != nil {
		return contract.RecoverySet{}, err
	}
	if err := checkRecoveryConfigurations(entries); err != nil {
		return contract.RecoverySet{}, err
	}
	set := contract.RecoverySet{
		Directory: dir, State: clonePersistentState(fs.state), Entries: entries, Files: make(map[string]string),
	}
	raw, err := readUpgradeFile(filepath.Join(dir, _logFileName))
	if err != nil {
		return contract.RecoverySet{}, err
	}
	set.Files[_logFileName] = recoveryHash(raw)
	if fs.state.SnapshotID != "" {
		if err := inspectRecoverySnapshot(&set); err != nil {
			return contract.RecoverySet{}, err
		}
	}
	// Повторное строгое чтение исключает смешивание двух версий журнала
	// во время валидации; внешняя изоляция писателей остаётся обязательной.
	check := newFileStorage(dir, defaultWriteSeam(), defaultReadSeam())
	if err := check.loadAll(); err != nil {
		return contract.RecoverySet{}, err
	}
	if !reflect.DeepEqual(fs.state, check.state) || !reflect.DeepEqual(fs.journal, check.journal) {
		return contract.RecoverySet{}, errors.New("recovery source changed during inspection")
	}
	for name, want := range set.Files {
		data, err := readUpgradeFile(filepath.Join(dir, name))
		if err != nil {
			return contract.RecoverySet{}, err
		}
		if recoveryHash(data) != want {
			return contract.RecoverySet{}, errors.New("recovery source bytes changed during inspection")
		}
	}
	return set, nil
}

func checkRecoveryConfigurations(entries []contract.LogEntry) error {
	for _, entry := range entries {
		if entry.Type != contract.LogConfiguration {
			continue
		}
		var cfg contract.Configuration
		d := gob.NewDecoder(bytes.NewReader(entry.Data))
		if err := d.Decode(&cfg); err != nil {
			return err
		}
		if err := validateStateConfiguration(cfg); err != nil {
			return err
		}
	}
	return nil
}

func inspectRecoverySnapshot(set *contract.RecoverySet) error {
	id := set.State.SnapshotID
	if filepath.Base(id) != id || id == "." || id == ".." {
		return errors.New("invalid recovery snapshot ID")
	}
	path := filepath.Join(set.Directory, _snapshotsSubdir)
	raw, err := readUpgradeFile(filepath.Join(path, id, _metaFileName))
	if err != nil {
		return err
	}
	var disk fileSnapshotMeta
	d := gob.NewDecoder(bytes.NewReader(raw))
	if err := d.Decode(&disk); err != nil {
		return err
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return errors.New("trailing recovery snapshot metadata")
	}
	s := set.State
	if disk.Index != s.LastSnapshotIndex || disk.Term != s.LastSnapshotTerm ||
		disk.ConfigIndex != s.SnapshotConfigIndex || !reflect.DeepEqual(disk.Configuration, s.SnapshotConfiguration) {
		return errors.New("recovery snapshot does not match WAL")
	}
	data, err := readUpgradeSnapshot(path, id, &disk, &FileSnapshot{path: path, ops: defaultSnapshotFileOps()})
	if err != nil {
		return err
	}
	set.Snapshot = &disk.SnapshotMeta
	set.Files[filepath.Join(_snapshotsSubdir, id, _metaFileName)] = recoveryHash(raw)
	set.Files[filepath.Join(_snapshotsSubdir, id, _stateFileName)] = recoveryHash(data)
	return nil
}

func recoveryHash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// ReadRecoverySet возвращает результат InspectRecoverySource для каталога
// хранилища. Вызывайте метод только после полной остановки владельца
// хранилища. Метод не изменяет и не синхронизирует файлы.
func (fs *FileStorage) ReadRecoverySet() (contract.RecoverySet, error) {
	return InspectRecoverySource(fs.dir)
}

// PublishRecoveryManifest записывает data в новый файл рядом с каталогом
// данных. К абсолютному пути каталога добавляются «.recovery-»,
// шестнадцатеричная запись SHA-256 от requestID и расширение «.json».
//
// Метод возвращает путь после записи, синхронизации и закрытия файла,
// а также синхронизации родительского каталога. Если после создания файла
// произошла ошибка, он может остаться неполным. Повторный вызов с тем же
// requestID не перезапишет существующий файл.
func (fs *FileStorage) PublishRecoveryManifest(requestID string, data []byte) (string, error) {
	dir, err := filepath.Abs(fs.dir)
	if err != nil {
		return "", err
	}
	path := dir + ".recovery-" + recoveryHash([]byte(requestID)) + ".json"
	return publishRecoveryManifest(path, data, recoveryManifestOps{
		create: func(path string) (recoveryManifestFile, error) {
			return os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		},
		syncDir: syncStorageDir,
	})
}

type recoveryManifestFile interface {
	io.Writer
	Sync() error
	Close() error
}
type recoveryManifestOps struct {
	create  func(string) (recoveryManifestFile, error)
	syncDir func(string) error
}

func publishRecoveryManifest(path string, data []byte, ops recoveryManifestOps) (string, error) {
	f, err := ops.create(path)
	if err != nil {
		return "", err
	}
	n, writeErr := f.Write(data)
	if writeErr == nil && n != len(data) {
		writeErr = io.ErrShortWrite
	}
	syncErr := f.Sync()
	closeErr := f.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return "", fmt.Errorf("publish recovery manifest: %w", err)
	}
	if err := ops.syncDir(filepath.Dir(path)); err != nil {
		return "", err
	}
	return path, nil
}
