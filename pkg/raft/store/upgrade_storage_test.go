package store

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

func upgradeFixture(t *testing.T, snapshot bool) (string, contract.PersistentState, []contract.LogEntry) {
	t.Helper()
	dir := t.TempDir()
	state, entries := recoverySnapshotState()
	if !snapshot {
		state.LastSnapshotIndex = -1
		state.LastSnapshotTerm = -1
		state.SnapshotID = ""
		state.SnapshotConfigIndex = -1
		state.SnapshotConfiguration = contract.Configuration{}
		entries = []contract.LogEntry{{Index: 0, Term: 1, Type: contract.LogCommand, Data: []byte("value")}}
	}
	fs := NewFileStorage(dir)
	for _, key := range []string{stateTermKey, stateVoteKey, stateSnapshotIndexKey, stateSnapshotTermKey} {
		value, err := stateScalar(state, key)
		if err != nil {
			t.Fatal(err)
		}
		fs.Set(key, value)
	}
	fs.RewriteLog(entries)
	if snapshot {
		snapshots, err := NewFileSnapshot(dir, 10)
		if err != nil {
			t.Fatal(err)
		}
		sink, err := snapshots.Create(state.LastSnapshotIndex, state.LastSnapshotTerm, state.SnapshotConfigIndex, state.SnapshotConfiguration)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sink.Write([]byte("snapshot contents")); err != nil {
			t.Fatal(err)
		}
		if err := sink.Close(); err != nil {
			t.Fatal(err)
		}
		state.SnapshotID = sink.ID()
	}
	return dir, state, entries
}

func assertUpgradeState(t *testing.T, dir string, want contract.PersistentState, entries []contract.LogEntry) {
	t.Helper()
	got, logs, err := NewFileStorage(dir).LoadState()
	if err != nil || !reflect.DeepEqual(got, want) || !reflect.DeepEqual(logs, entries) {
		t.Fatalf("state mismatch: got=%+v logs=%+v err=%v want=%+v logs=%+v", got, logs, err, want, entries)
	}
}

func TestUpgradeV3Sources(t *testing.T) {
	for _, snapshot := range []bool{false, true} {
		t.Run(fmt.Sprint(snapshot), func(t *testing.T) {
			dir, state, entries := upgradeFixture(t, snapshot)
			before := upgradeTree(t, dir)
			if err := UpgradeFileStorageV3(dir, nil); err != nil {
				t.Fatal(err)
			}
			assertUpgradeState(t, dir, state, entries)
			after := upgradeTree(t, dir)
			for name, data := range before {
				if name != _logFileName && !bytes.Equal(data, after[name]) {
					t.Fatalf("source changed: %s", name)
				}
			}
			if !bytes.Equal(before[_logFileName], after[filepath.Join(upgradeBackup, _logFileName)]) {
				t.Fatal("backup log mismatch")
			}
			// Архивные скаляры не участвуют в повторной миграции v4.
			if err := os.WriteFile(filepath.Join(dir, stateTermKey+_dataFileSuffix), []byte("invalid archived scalar"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := UpgradeFileStorageV3(dir, nil); err != nil {
				t.Fatal(err)
			}
			assertUpgradeState(t, dir, state, entries)
		})
	}
}

func upgradeTree(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	files := map[string][]byte{}
	err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		name, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(path)
		files[name] = data
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func changeUpgradeMeta(t *testing.T, dir, id string, change func(*fileSnapshotMeta)) {
	t.Helper()
	path := filepath.Join(dir, _snapshotsSubdir, id, _metaFileName)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var meta fileSnapshotMeta
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&meta); err != nil {
		t.Fatal(err)
	}
	change(&meta)
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(meta); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
}

func changeUpgradeScalar(t *testing.T, dir, key string, value int) {
	t.Helper()
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(value); err != nil {
		t.Fatal(err)
	}
	NewFileStorage(dir).Set(key, b.Bytes())
}

func TestUpgradeV3RejectsInvalidSource(t *testing.T) {
	tests := []struct {
		name, reason string
		change       func(*testing.T, string, contract.PersistentState)
	}{
		{"missing_term", "missing legacy key", func(t *testing.T, d string, s contract.PersistentState) {
			if err := os.Remove(filepath.Join(d, stateTermKey+_dataFileSuffix)); err != nil {
				t.Fatal(err)
			}
		}},
		{"missing_pair", "incomplete legacy snapshot pair", func(t *testing.T, d string, s contract.PersistentState) {
			if err := os.Remove(filepath.Join(d, stateSnapshotTermKey+_dataFileSuffix)); err != nil {
				t.Fatal(err)
			}
		}},
		{"mixed_pair", "matching snapshot not found", func(t *testing.T, d string, s contract.PersistentState) {
			changeUpgradeScalar(t, d, stateSnapshotTermKey, 2)
		}},
		{"absent_pair_with_snapshot", "ambiguous legacy source", func(t *testing.T, d string, s contract.PersistentState) {
			changeUpgradeScalar(t, d, stateSnapshotIndexKey, -1)
			changeUpgradeScalar(t, d, stateSnapshotTermKey, -1)
		}},
		{"crc", "CRC mismatch", func(t *testing.T, d string, s contract.PersistentState) {
			if err := os.WriteFile(filepath.Join(d, _snapshotsSubdir, s.SnapshotID, _stateFileName), []byte("bad"), 0o600); err != nil {
				t.Fatal(err)
			}
		}},
		{"size", "size mismatch", func(t *testing.T, d string, s contract.PersistentState) {
			changeUpgradeMeta(t, d, s.SnapshotID, func(m *fileSnapshotMeta) { m.Size++ })
		}},
		{"config_empty", "no servers", func(t *testing.T, d string, s contract.PersistentState) {
			changeUpgradeMeta(t, d, s.SnapshotID, func(m *fileSnapshotMeta) { m.Configuration = contract.Configuration{} })
		}},
		{"config_above", "invalid snapshot reference", func(t *testing.T, d string, s contract.PersistentState) {
			changeUpgradeMeta(t, d, s.SnapshotID, func(m *fileSnapshotMeta) { m.ConfigIndex = m.Index + 1 })
		}},
		{"config_negative", "invalid snapshot reference", func(t *testing.T, d string, s contract.PersistentState) {
			changeUpgradeMeta(t, d, s.SnapshotID, func(m *fileSnapshotMeta) { m.ConfigIndex = -1 })
		}},
		{"version", "invalid ID or version", func(t *testing.T, d string, s contract.PersistentState) {
			changeUpgradeMeta(t, d, s.SnapshotID, func(m *fileSnapshotMeta) { m.Version++ })
		}},
		{"id", "invalid ID or version", func(t *testing.T, d string, s contract.PersistentState) {
			changeUpgradeMeta(t, d, s.SnapshotID, func(m *fileSnapshotMeta) { m.ID = "other" })
		}},
		{"suffix_gap", "does not follow snapshot", func(t *testing.T, d string, s contract.PersistentState) {
			NewFileStorage(d).RewriteLog([]contract.LogEntry{{Index: 3, Term: 3, Type: contract.LogNoop}})
		}},
		{"boundary_term", "boundary term mismatch", func(t *testing.T, d string, s contract.PersistentState) {
			NewFileStorage(d).RewriteLog([]contract.LogEntry{{Index: 1, Term: 2, Type: contract.LogNoop}})
		}},
		{"future_term", "term exceeds", func(t *testing.T, d string, s contract.PersistentState) {
			NewFileStorage(d).RewriteLog([]contract.LogEntry{{Index: 2, Term: 4, Type: contract.LogNoop}})
		}},
		{"unreadable_extra_meta", "metadata", func(t *testing.T, d string, s contract.PersistentState) {
			path := filepath.Join(d, _snapshotsSubdir, "extra")
			if err := os.Mkdir(path, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(path, _metaFileName), []byte("bad"), 0o600); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir, state, _ := upgradeFixture(t, true)
			tt.change(t, dir, state)
			before := upgradeTree(t, dir)
			err := UpgradeFileStorageV3(dir, nil)
			if err == nil || !strings.Contains(err.Error(), tt.reason) {
				t.Fatalf("expected %q, got %v", tt.reason, err)
			}
			if !reflect.DeepEqual(before, upgradeTree(t, dir)) {
				t.Fatal("rejected source was changed")
			}
		})
	}
}

func TestUpgradeV3MissingSnapshotKeys(t *testing.T) {
	dir, state, entries := upgradeFixture(t, false)
	for _, key := range []string{stateSnapshotIndexKey, stateSnapshotTermKey} {
		if err := os.Remove(filepath.Join(dir, key+_dataFileSuffix)); err != nil {
			t.Fatal(err)
		}
	}
	if err := UpgradeFileStorageV3(dir, nil); err != nil {
		t.Fatal(err)
	}
	assertUpgradeState(t, dir, state, entries)
}

func TestUpgradeV3DuplicateSnapshots(t *testing.T) {
	for _, equal := range []bool{true, false} {
		t.Run(fmt.Sprint(equal), func(t *testing.T) {
			dir, state, entries := upgradeFixture(t, true)
			original := filepath.Join(dir, _snapshotsSubdir, state.SnapshotID)
			target := filepath.Join(dir, _snapshotsSubdir, "000-first")
			if err := os.Mkdir(target, 0o700); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{_metaFileName, _stateFileName} {
				data, err := os.ReadFile(filepath.Join(original, name))
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(target, name), data, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			changeUpgradeMeta(t, dir, "000-first", func(m *fileSnapshotMeta) {
				m.ID = "000-first"
				if !equal {
					m.ConfigIndex = 1
				}
			})
			before := upgradeTree(t, dir)
			err := UpgradeFileStorageV3(dir, nil)
			if equal {
				if err != nil {
					t.Fatal(err)
				}
				state.SnapshotID = "000-first"
				assertUpgradeState(t, dir, state, entries)
			} else {
				if err == nil || !strings.Contains(err.Error(), "ambiguous snapshots") {
					t.Fatalf("expected ambiguity, got %v", err)
				}
				if !reflect.DeepEqual(before, upgradeTree(t, dir)) {
					t.Fatal("ambiguous source changed")
				}
			}
		})
	}
}

func TestUpgradeV3OperationFailures(t *testing.T) {
	// Каждая фактически выполненная подменяемая операция получает отказ;
	// повтор проверяется ещё с одним отказом, затем без него.
	dir, _, _ := upgradeFixture(t, true)
	var operations []string
	write := upgradeFailureSeam(defaultWriteSeam(), -1, &operations)
	if err := upgradeFileStorageV3(dir, nil, write); err != nil {
		t.Fatal(err)
	}
	for point, name := range operations {
		t.Run(fmt.Sprintf("%03d_%s", point, name), func(t *testing.T) {
			dir, state, entries := upgradeFixture(t, true)
			before := upgradeTree(t, dir)
			var seen []string
			err := upgradeFileStorageV3(dir, nil, upgradeFailureSeam(defaultWriteSeam(), point, &seen))
			if err == nil {
				t.Fatalf("failure %d not injected: %v", point, seen)
			}
			for path, data := range before {
				if path == _logFileName {
					continue
				}
				got, e := os.ReadFile(filepath.Join(dir, path))
				if e != nil || !bytes.Equal(data, got) {
					t.Fatalf("source changed %s: %v", path, e)
				}
			}
			raw, e := os.ReadFile(filepath.Join(dir, _logFileName))
			if e != nil {
				t.Fatal(e)
			}
			if !bytes.Equal(raw, before[_logFileName]) {
				if _, e := scanAtomicFile(raw); e != nil {
					t.Fatalf("neither old nor whole v4: %v", e)
				}
			}
			seen = nil
			_ = upgradeFileStorageV3(dir, nil, upgradeFailureSeam(defaultWriteSeam(), 0, &seen))
			err = UpgradeFileStorageV3(dir, nil)
			if err != nil {
				// Незавершённый manifest нельзя считать свидетельством владения.
				if !strings.Contains(err.Error(), "manifest") {
					t.Fatal(err)
				}
				return
			}
			assertUpgradeState(t, dir, state, entries)
		})
	}
}

func upgradeFailureSeam(base writeSeam, point int, seen *[]string) writeSeam {
	fail := func(name string) error {
		*seen = append(*seen, name)
		if len(*seen)-1 == point {
			return errors.New("injected migration failure")
		}
		return nil
	}
	w := base
	w.openLog = func(d, n string) (writeAtFile, int64, error) {
		if err := fail("open"); err != nil {
			return nil, 0, err
		}
		return base.openLog(d, n)
	}
	w.createTmp = func(d, n string) (writeAtFile, error) {
		if err := fail("create"); err != nil {
			return nil, err
		}
		return base.createTmp(d, n)
	}
	w.writeLog = func(f writeAtFile, b []byte, o int64) error {
		if err := fail("write"); err != nil {
			return err
		}
		return base.writeLog(f, b, o)
	}
	w.writeHeader = func(f writeAtFile, b []byte) error {
		if err := fail("header"); err != nil {
			return err
		}
		return base.writeHeader(f, b)
	}
	w.writePayload = func(f writeAtFile, b []byte) error {
		if err := fail("payload"); err != nil {
			return err
		}
		return base.writePayload(f, b)
	}
	w.syncFile = func(f writeAtFile) error {
		if err := fail("sync"); err != nil {
			return err
		}
		return base.syncFile(f)
	}
	w.closeFile = func(f writeAtFile) error { return errors.Join(base.closeFile(f), fail("close")) }
	w.rename = func(d, a, b string) error {
		if err := fail("rename"); err != nil {
			return err
		}
		return base.rename(d, a, b)
	}
	w.syncDir = func(d string) error {
		if err := fail("directory"); err != nil {
			return err
		}
		return base.syncDir(d)
	}
	return w
}

func TestUpgradeV3BackupAndInventory(t *testing.T) {
	for _, mode := range []string{"extra_and_tmp", "foreign_tmp", "empty_tmp", "foreign_backup", "matching_backup"} {
		t.Run(mode, func(t *testing.T) {
			dir, state, entries := upgradeFixture(t, true)
			tmp := filepath.Join(dir, upgradeBackup+_tmpSuffix)
			switch mode {
			case "extra_and_tmp":
				snapshots := &FileSnapshot{path: filepath.Join(dir, _snapshotsSubdir), retain: 10, ops: defaultSnapshotFileOps()}
				sink, err := snapshots.Create(9, 3, 0, state.SnapshotConfiguration)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := sink.Write([]byte("not active")); err != nil {
					t.Fatal(err)
				}
				if err := sink.Close(); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(snapshots.path, sink.ID(), _stateFileName), []byte("corrupt extra"), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Mkdir(filepath.Join(snapshots.path, "unfinished.tmp"), 0o700); err != nil {
					t.Fatal(err)
				}
			case "foreign_tmp", "empty_tmp":
				if err := os.Mkdir(tmp, 0o700); err != nil {
					t.Fatal(err)
				}
				if mode == "foreign_tmp" {
					if err := os.WriteFile(filepath.Join(tmp, "foreign"), []byte("keep"), 0o600); err != nil {
						t.Fatal(err)
					}
				}
			case "foreign_backup":
				if err := os.Mkdir(filepath.Join(dir, upgradeBackup), 0o700); err != nil {
					t.Fatal(err)
				}
			case "matching_backup":
				w := defaultWriteSeam()
				w.rename = func(d, a, b string) error {
					if b == filepath.Join(dir, _logFileName) {
						return errors.New("stop before WAL")
					}
					return os.Rename(a, b)
				}
				if err := upgradeFileStorageV3(dir, nil, w); err == nil {
					t.Fatal("expected stop")
				}
			}
			before := upgradeTree(t, dir)
			err := UpgradeFileStorageV3(dir, nil)
			if strings.HasPrefix(mode, "foreign") {
				if err == nil {
					t.Fatal("foreign backup accepted")
				}
				if !reflect.DeepEqual(before, upgradeTree(t, dir)) {
					t.Fatal("foreign data changed")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			assertUpgradeState(t, dir, state, entries)
		})
	}
}

type (
	upgradeClosingStore struct{ contract.SnapshotStore }
	upgradeBadClose     struct{ io.ReadCloser }
)

func (r upgradeBadClose) Close() error {
	return errors.Join(r.ReadCloser.Close(), errors.New("injected reader close"))
}

func (s upgradeClosingStore) Open(id string) (*contract.SnapshotMeta, io.ReadCloser, error) {
	m, r, e := s.SnapshotStore.Open(id)
	if e != nil {
		return m, r, e
	}
	return m, upgradeBadClose{r}, nil
}

func TestUpgradeV3SnapshotCloseFailure(t *testing.T) {
	dir, _, _ := upgradeFixture(t, true)
	before := upgradeTree(t, dir)
	err := UpgradeFileStorageV3(dir, upgradeClosingStore{&FileSnapshot{path: filepath.Join(dir, _snapshotsSubdir), ops: defaultSnapshotFileOps()}})
	if err == nil || !strings.Contains(err.Error(), "injected reader close") {
		t.Fatalf("unexpected result %v", err)
	}
	if !reflect.DeepEqual(before, upgradeTree(t, dir)) {
		t.Fatal("source changed")
	}
}

func TestUpgradeV3PublicationOrder(t *testing.T) {
	dir, state, _ := upgradeFixture(t, true)
	var events []string
	w := defaultWriteSeam()
	base := w
	w.syncFile = func(f writeAtFile) error {
		events = append(events, "file:"+f.(*os.File).Name())
		return base.syncFile(f)
	}
	w.syncDir = func(d string) error { events = append(events, "dir:"+d); return base.syncDir(d) }
	w.rename = func(d, a, b string) error { events = append(events, "rename:"+b); return base.rename(d, a, b) }
	if err := upgradeFileStorageV3(dir, nil, w); err != nil {
		t.Fatal(err)
	}
	snap := filepath.Join(dir, _snapshotsSubdir, state.SnapshotID)
	want := []string{"file:" + filepath.Join(snap, _stateFileName), "file:" + filepath.Join(snap, _metaFileName), "dir:" + snap, "dir:" + filepath.Dir(snap), "rename:" + filepath.Join(dir, upgradeBackup), "dir:" + dir, "file:" + filepath.Join(dir, _logFileName+_tmpSuffix), "rename:" + filepath.Join(dir, _logFileName), "dir:" + dir}
	next := 0
	for _, event := range events {
		if next < len(want) && event == want[next] {
			next++
		}
	}
	if next != len(want) {
		t.Fatalf("publication order mismatch: %v; want %v", events, want)
	}
	t.Logf("snapshot anchoring and publication order: %v", events)
}

func TestUpgradeV3ConfigAtZero(t *testing.T) {
	for _, typ := range []contract.LogType{contract.LogNoop, contract.LogCommand, contract.LogConfiguration} {
		t.Run(fmt.Sprint(typ), func(t *testing.T) {
			dir, state, _ := upgradeFixture(t, true)
			var data []byte
			if typ == contract.LogConfiguration {
				var b bytes.Buffer
				if err := gob.NewEncoder(&b).Encode(state.SnapshotConfiguration); err != nil {
					t.Fatal(err)
				}
				data = b.Bytes()
			}
			entries := []contract.LogEntry{{Index: 0, Term: 1, Type: typ, Data: data}, {Index: 1, Term: 1, Type: contract.LogNoop}, {Index: 2, Term: 2, Type: contract.LogNoop}}
			NewFileStorage(dir).RewriteLog(entries)
			if err := UpgradeFileStorageV3(dir, nil); err != nil {
				t.Fatal(err)
			}
			assertUpgradeState(t, dir, state, entries)
		})
	}
}

func TestUpgradeV3RejectsDamagedV4WithoutFallback(t *testing.T) {
	dir, _, _ := upgradeFixture(t, false)
	if err := UpgradeFileStorageV3(dir, nil); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, _logFileName)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 1
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	before := upgradeTree(t, dir)
	if err := UpgradeFileStorageV3(dir, nil); err == nil {
		t.Fatal("corrupt v4 accepted")
	}
	if !reflect.DeepEqual(before, upgradeTree(t, dir)) {
		t.Fatal("corrupt v4 changed or fallback used")
	}
}

func TestUpgradeV3EmptyAndIncompleteTail(t *testing.T) {
	for _, mode := range []string{"empty", "tail"} {
		t.Run(mode, func(t *testing.T) {
			dir, state, entries := upgradeFixture(t, false)
			if mode == "empty" {
				entries = []contract.LogEntry{}
				NewFileStorage(dir).RewriteLog(entries)
			} else {
				packet, err := encodeLogBatch([]contract.LogEntry{{Index: 1, Term: 2, Type: contract.LogCommand, Data: []byte("unfinished")}})
				if err != nil {
					t.Fatal(err)
				}
				f, err := os.OpenFile(filepath.Join(dir, _logFileName), os.O_APPEND|os.O_WRONLY, 0o600)
				if err != nil {
					t.Fatal(err)
				}
				_, err = f.Write(packet[:len(packet)-1])
				if err := errors.Join(err, f.Close()); err != nil {
					t.Fatal(err)
				}
			}
			original, err := os.ReadFile(filepath.Join(dir, _logFileName))
			if err != nil {
				t.Fatal(err)
			}
			if err := UpgradeFileStorageV3(dir, nil); err != nil {
				t.Fatal(err)
			}
			got, logs, err := NewFileStorage(dir).LoadState()
			if err != nil || !reflect.DeepEqual(got, state) || len(logs) != len(entries) {
				t.Fatalf("unexpected recovered state: %+v %+v %v", got, logs, err)
			}
			backup, err := os.ReadFile(filepath.Join(dir, upgradeBackup, _logFileName))
			if err != nil || !bytes.Equal(original, backup) {
				t.Fatalf("source bytes were normalized in backup: %v", err)
			}
		})
	}
}

func TestUpgradeV3NoMatchingSnapshot(t *testing.T) {
	dir, state, _ := upgradeFixture(t, true)
	changeUpgradeMeta(t, dir, state.SnapshotID, func(meta *fileSnapshotMeta) { meta.Term = 2 })
	before := upgradeTree(t, dir)
	if err := UpgradeFileStorageV3(dir, nil); err == nil || !strings.Contains(err.Error(), "matching snapshot not found") {
		t.Fatalf("unexpected result: %v", err)
	}
	if !reflect.DeepEqual(before, upgradeTree(t, dir)) {
		t.Fatal("missing basis changed source")
	}
}

func TestUpgradeV3RenameWindowRepeatedFailure(t *testing.T) {
	for _, keepNew := range []bool{false, true} {
		t.Run(fmt.Sprintf("retain_new_%t", keepNew), func(t *testing.T) {
			dir, state, entries := upgradeFixture(t, true)
			original, err := os.ReadFile(filepath.Join(dir, _logFileName))
			if err != nil {
				t.Fatal(err)
			}
			for attempt := 0; attempt < 2; attempt++ {
				published := false
				w := defaultWriteSeam()
				base := w
				w.rename = func(d, a, b string) error {
					err := base.rename(d, a, b)
					if err == nil && b == filepath.Join(dir, _logFileName) {
						published = true
					}
					return err
				}
				w.syncDir = func(d string) error {
					if published && d == dir {
						return errors.New("interrupted WAL directory sync")
					}
					return base.syncDir(d)
				}
				if err := upgradeFileStorageV3(dir, nil, w); err == nil {
					t.Fatal("expected publication interruption")
				}
				raw, err := os.ReadFile(filepath.Join(dir, _logFileName))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := scanAtomicFile(raw); err != nil {
					t.Fatalf("incomplete published v4: %v", err)
				}
				// Два допустимых исхода имени после несинхронизированного rename
				// задаются явно. Это модель, а не отключение питания файловой системы.
				if !keepNew || attempt == 0 {
					if err := os.WriteFile(filepath.Join(dir, _logFileName), original, 0o600); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := UpgradeFileStorageV3(dir, nil); err != nil {
				t.Fatal(err)
			}
			assertUpgradeState(t, dir, state, entries)
			t.Logf("two publication failures, final durable name retains_new=%t, full recovered state=%+v", keepNew, state)
		})
	}
}
