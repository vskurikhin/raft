package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

const (
	upgradeBackup       = "d3-v3-backup"
	upgradeManifestName = "manifest.json"
)

type upgradeSource struct {
	state         contract.PersistentState
	entries       []encodedLogEntry
	files         map[string][]byte
	snapshotFiles map[string][]byte
	inventory     []string
}

type upgradeManifest struct {
	Version       int                      `json:"Version"`
	State         contract.PersistentState `json:"State"`
	Files         map[string]string        `json:"Files"`
	SnapshotFiles map[string]string        `json:"SnapshotFiles"`
	Inventory     []string                 `json:"Inventory"`
}

// UpgradeFileStorageV3 переводит файловое хранилище с версии 3 на версию 4.
// До вызова остановите кластер и создайте независимую полную резервную копию.
// На время обновления исключите параллельную запись в хранилище.
// При snapshots == nil функция читает снимки из каталога <dir>/snapshots.
func UpgradeFileStorageV3(dir string, snapshots contract.SnapshotStore) error {
	return upgradeFileStorageV3(dir, snapshots, defaultWriteSeam())
}

func upgradeFileStorageV3(dir string, snapshots contract.SnapshotStore, write writeSeam) error {
	if err := upgradeStorage(dir, snapshots, write); err != nil {
		return fmt.Errorf("upgrade storage %s: %w; keep the cluster stopped, "+
			"preserve a full copy and inspect the source before retrying", dir, err)
	}
	return nil
}

func upgradeStorage(dir string, snapshots contract.SnapshotStore, write writeSeam) error {
	fs := &FileStorage{dir: dir, data: make(map[string][]byte), read: defaultReadSeam(), write: write}
	if err := fs.loadAll(); err != nil {
		return err
	}
	if !fs.journal.exists {
		return errors.New("legacy log.dat is missing")
	}
	parents, err := storageParents(dir)
	if err != nil {
		return err
	}
	fs.parents = parents
	if fs.atomic {
		_, _, err := fs.LoadState()
		return err
	}
	source, err := readUpgradeSource(fs, snapshots)
	if err != nil {
		return err
	}
	// Повторная проверка выполняется до первого изменения каталога данных.
	check := &FileStorage{dir: dir, data: make(map[string][]byte), read: defaultReadSeam(), write: write}
	if err := check.loadAll(); err != nil {
		return err
	}
	again, err := readUpgradeSource(check, snapshots)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(source, again) {
		return errors.New("migration source changed")
	}
	if err := anchorUpgradeSnapshot(dir, source, write); err != nil {
		return err
	}
	for _, parent := range parents {
		if err := write.syncDir(parent); err != nil {
			return err
		}
	}
	if err := createUpgradeBackup(dir, source, write); err != nil {
		return err
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	_, err = fs.writeAtomicLocked(atomicBase, source.state, source.entries)
	return err
}

func readUpgradeSource(fs *FileStorage, snapshots contract.SnapshotStore) (*upgradeSource, error) {
	source := &upgradeSource{files: make(map[string][]byte), snapshotFiles: make(map[string][]byte)}
	source.state.LastSnapshotIndex, source.state.LastSnapshotTerm, source.state.SnapshotConfigIndex = -1, -1, -1
	keys := []string{stateTermKey, stateVoteKey, stateSnapshotIndexKey, stateSnapshotTermKey}
	fields := []*int{
		&source.state.CurrentTerm, &source.state.VotedFor,
		&source.state.LastSnapshotIndex, &source.state.LastSnapshotTerm,
	}
	_, hasIndex := fs.data[stateSnapshotIndexKey]
	_, hasTerm := fs.data[stateSnapshotTermKey]
	if hasIndex != hasTerm {
		return nil, errors.New("incomplete legacy snapshot pair")
	}
	for i, key := range keys {
		payload, ok := fs.data[key]
		if !ok {
			if i < 2 {
				return nil, fmt.Errorf("missing legacy key %s", key)
			}
			continue
		}
		decoder := gob.NewDecoder(bytes.NewReader(payload))
		if err := decoder.Decode(fields[i]); err != nil {
			return nil, fmt.Errorf("decode %s: %w", key, err)
		}
		var extra any
		if err := decoder.Decode(&extra); err != io.EOF {
			return nil, fmt.Errorf("trailing data in %s", key)
		}
	}
	for _, name := range append([]string{_logFileName}, scalarUpgradeNames(fs.data)...) {
		data, err := readUpgradeFile(filepath.Join(fs.dir, name))
		if err != nil {
			return nil, err
		}
		source.files[name] = data
	}
	if _, err := decodeCachedEntries(fs.journal.entries); err != nil {
		return nil, err
	}
	source.entries = fs.journal.entries
	if err := selectUpgradeSnapshot(fs.dir, snapshots, source); err != nil {
		return nil, err
	}
	if err := validateAtomicState(source.state, source.entries); err != nil {
		return nil, err
	}
	return source, nil
}

func scalarUpgradeNames(data map[string][]byte) []string {
	var names []string
	for _, key := range []string{stateTermKey, stateVoteKey, stateSnapshotIndexKey, stateSnapshotTermKey} {
		if _, ok := data[key]; ok {
			names = append(names, key+_dataFileSuffix)
		}
	}
	return names
}

func readUpgradeFile(path string) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("migration source %s is not a regular file", path)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	data, readErr := io.ReadAll(f)
	return data, errors.Join(readErr, f.Close())
}

func selectUpgradeSnapshot(dir string, snapshots contract.SnapshotStore, source *upgradeSource) error {
	path := filepath.Join(dir, _snapshotsSubdir)
	objects, err := os.ReadDir(path)
	if os.IsNotExist(err) {
		objects = nil
	} else if err != nil {
		return err
	}
	if snapshots == nil {
		snapshots = &FileSnapshot{path: path, ops: defaultSnapshotFileOps()}
	}
	var selected []byte
	for _, object := range objects {
		id := object.Name()
		source.inventory = append(source.inventory, id)
		if strings.HasSuffix(id, _tmpSuffix) {
			continue
		}
		if !object.IsDir() {
			return fmt.Errorf("snapshot %s is not a directory", id)
		}
		raw, err := readUpgradeFile(filepath.Join(path, id, _metaFileName))
		if err != nil {
			return err
		}
		var disk fileSnapshotMeta
		if err := gob.NewDecoder(bytes.NewReader(raw)).Decode(&disk); err != nil {
			return fmt.Errorf("snapshot %s metadata: %w", id, err)
		}
		if source.state.LastSnapshotIndex == -1 && source.state.LastSnapshotTerm == -1 {
			return errors.New("ambiguous legacy source: snapshots without snapshot boundary")
		}
		if disk.Index != source.state.LastSnapshotIndex || disk.Term != source.state.LastSnapshotTerm {
			continue
		}
		data, err := readUpgradeSnapshot(path, id, &disk, snapshots)
		if err != nil {
			return err
		}

		state := source.state
		state.SnapshotID = id
		state.SnapshotConfigIndex = disk.ConfigIndex
		state.SnapshotConfiguration = disk.Configuration
		if err := validateAtomicState(state, source.entries); err != nil {
			return fmt.Errorf("snapshot %s: %w", id, err)
		}
		if source.state.SnapshotID != "" {
			if !bytes.Equal(selected, data) || source.state.SnapshotConfigIndex != disk.ConfigIndex ||
				!reflect.DeepEqual(source.state.SnapshotConfiguration, disk.Configuration) {
				return errors.New("ambiguous snapshots")
			}
			continue
		}
		// ReadDir возвращает имена в лексикографическом порядке.
		source.state = state
		selected = data
		source.snapshotFiles[filepath.Join(_snapshotsSubdir, id, _stateFileName)] = data
		source.snapshotFiles[filepath.Join(_snapshotsSubdir, id, _metaFileName)] = raw
	}
	if source.state.LastSnapshotIndex >= 0 && source.state.SnapshotID == "" {
		return errors.New("matching snapshot not found")
	}
	return nil
}

func anchorUpgradeSnapshot(dir string, source *upgradeSource, write writeSeam) error {
	if source.state.SnapshotID == "" {
		return nil
	}
	path := filepath.Join(dir, _snapshotsSubdir, source.state.SnapshotID)
	for _, name := range []string{_stateFileName, _metaFileName} {
		f, _, err := write.openLog(path, name)
		if err != nil {
			return err
		}
		if err := errors.Join(write.syncFile(f), write.closeFile(f)); err != nil {
			return err
		}
	}
	if err := write.syncDir(path); err != nil {
		return err
	}
	return write.syncDir(filepath.Dir(path))
}

func upgradeHashes(files map[string][]byte) map[string]string {
	hashes := make(map[string]string, len(files))
	for name, data := range files {
		hashes[name] = fmt.Sprintf("%x", sha256.Sum256(data))
	}
	return hashes
}

func createUpgradeBackup(dir string, source *upgradeSource, write writeSeam) error {
	//nolint:musttag // Вложенный PersistentState использует экспортируемые имена общего контракта без JSON-тегов.
	manifest, err := json.MarshalIndent(upgradeManifest{
		Version: 1, State: source.state, Files: upgradeHashes(source.files),
		SnapshotFiles: upgradeHashes(source.snapshotFiles), Inventory: source.inventory,
	}, "", "  ")
	if err != nil {
		return err
	}
	final := filepath.Join(dir, upgradeBackup)
	tmp := final + _tmpSuffix
	if _, err := os.Lstat(final); err == nil {
		return verifyUpgradeBackup(final, manifest, source.files, write)
	} else if !os.IsNotExist(err) {
		return err
	}
	if err := resetUpgradeTemporary(tmp, manifest, source.files, write); err != nil {
		return err
	}
	if err := os.Mkdir(tmp, 0o700); err != nil {
		return err
	}
	if err := writeUpgradeFile(tmp, upgradeManifestName, manifest, write); err != nil {
		return err
	}
	if err := write.syncDir(tmp); err != nil {
		return err
	}
	if err := write.syncDir(dir); err != nil {
		return err
	}
	for _, name := range append([]string{_logFileName}, scalarUpgradeNamesFromFiles(source.files)...) {
		if err := writeUpgradeFile(tmp, name, source.files[name], write); err != nil {
			return err
		}
	}
	if err := write.syncDir(tmp); err != nil {
		return err
	}
	if err := write.rename(dir, tmp, final); err != nil {
		return err
	}
	return write.syncDir(dir)
}

func scalarUpgradeNamesFromFiles(files map[string][]byte) []string {
	var names []string
	for _, key := range []string{stateTermKey, stateVoteKey, stateSnapshotIndexKey, stateSnapshotTermKey} {
		name := key + _dataFileSuffix
		if _, ok := files[name]; ok {
			names = append(names, name)
		}
	}
	return names
}

func writeUpgradeFile(dir, name string, data []byte, write writeSeam) error {
	f, err := write.createTmp(dir, filepath.Join(dir, name))
	if err != nil {
		return err
	}
	if err := write.writeLog(f, data, 0); err != nil {
		return errors.Join(err, write.closeFile(f))
	}
	return errors.Join(write.syncFile(f), write.closeFile(f))
}

func resetUpgradeTemporary(path string, manifest []byte, files map[string][]byte, write writeSeam) error {
	if info, err := os.Lstat(path); err == nil {
		if !info.IsDir() {
			return fmt.Errorf("backup %s is not a directory", path)
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	entries, err := os.ReadDir(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(entries) > 0 {
		actual, err := readUpgradeFile(filepath.Join(path, upgradeManifestName))
		if err != nil {
			return err
		}
		if !bytes.Equal(actual, manifest) {
			return errors.New("temporary backup manifest does not match source")
		}
		for _, entry := range entries {
			if entry.Name() != upgradeManifestName {
				if _, ok := files[entry.Name()]; !ok {
					return errors.New("unknown file in temporary backup")
				}
			}
			if !entry.Type().IsRegular() {
				return errors.New("non-regular file in temporary backup")
			}
		}
	}
	for _, entry := range entries {
		if err := os.Remove(filepath.Join(path, entry.Name())); err != nil {
			return err
		}
	}
	if err := os.Remove(path); err != nil {
		return err
	}
	return write.syncDir(filepath.Dir(path))
}

func verifyUpgradeBackup(path string, manifest []byte, files map[string][]byte, write writeSeam) error {
	if info, err := os.Lstat(path); err == nil {
		if !info.IsDir() {
			return fmt.Errorf("backup %s is not a directory", path)
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	entries, err := os.ReadDir(path)
	if err != nil {
		return err
	}
	if len(entries) != len(files)+1 {
		return errors.New("backup file set mismatch")
	}
	expected := make(map[string][]byte, len(files)+1)
	for name, data := range files {
		expected[name] = data
	}
	expected[upgradeManifestName] = manifest
	for _, entry := range entries {
		want, ok := expected[entry.Name()]
		if !ok {
			return errors.New("unexpected backup file")
		}
		got, err := readUpgradeFile(filepath.Join(path, entry.Name()))
		if err != nil {
			return err
		}
		if !bytes.Equal(got, want) {
			return fmt.Errorf("backup %s does not match source", entry.Name())
		}
		f, _, err := write.openLog(path, entry.Name())
		if err != nil {
			return err
		}
		if err := errors.Join(write.syncFile(f), write.closeFile(f)); err != nil {
			return err
		}
	}
	if err := write.syncDir(path); err != nil {
		return err
	}
	return write.syncDir(filepath.Dir(path))
}

func checkUpgradeSnapshotCRC(meta *fileSnapshotMeta, data []byte) error {
	h := crc32.NewIEEE()
	if _, err := h.Write(data); err != nil {
		return err
	}
	if !bytes.Equal(meta.CRC, h.Sum(nil)) {
		return errors.New("snapshot CRC mismatch")
	}
	return nil
}

func readUpgradeSnapshot(path, id string, disk *fileSnapshotMeta, snapshots contract.SnapshotStore) ([]byte, error) {
	if disk.ID != id || disk.Version != contract.ProtocolVersion {
		return nil, fmt.Errorf("snapshot %s has invalid ID or version", id)
	}
	meta, reader, err := snapshots.Open(id)
	if err != nil {
		return nil, fmt.Errorf("snapshot %s open: %w", id, err)
	}
	if reader == nil {
		return nil, fmt.Errorf("snapshot %s returned no reader", id)
	}
	data, readErr := io.ReadAll(reader)
	if err := errors.Join(readErr, reader.Close()); err != nil {
		return nil, fmt.Errorf("snapshot %s read/close: %w", id, err)
	}
	if meta == nil || !reflect.DeepEqual(*meta, disk.SnapshotMeta) || int64(len(data)) != disk.Size {
		return nil, fmt.Errorf("snapshot %s metadata or size mismatch", id)
	}
	fileData, err := readUpgradeFile(filepath.Join(path, id, _stateFileName))
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(data, fileData) {
		return nil, fmt.Errorf("snapshot %s source mismatch", id)
	}
	// Проверка CRC не делегируется стороннему SnapshotStore.
	if err := checkUpgradeSnapshotCRC(disk, data); err != nil {
		return nil, fmt.Errorf("snapshot %s: %w", id, err)
	}
	return data, nil
}
