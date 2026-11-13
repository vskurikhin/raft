package store

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

func TestRecoverySourceReadOnly(t *testing.T) {
	for _, scenario := range []string{"valid", "empty", "legacy", "tail", "missing", "corrupt"} {
		t.Run(scenario, func(t *testing.T) {
			dir := t.TempDir()
			fs := NewFileStorage(dir)
			if scenario != "empty" {
				if scenario == "legacy" {
					fs.RewriteLog([]contract.LogEntry{{Index: 0, Term: 1, Type: contract.LogNoop}})
				} else {
					ss, err := NewFileSnapshot(dir, 2)
					if err != nil {
						t.Fatal(err)
					}
					if err := ss.EnableManagedRetention(); err != nil {
						t.Fatal(err)
					}
					state := cleanupPublish(t, ss, 4)
					fs.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog, Entries: cleanupSuffix(4)})
					cleanupPublish(t, ss, 10)
					if scenario == "tail" {
						f, err := os.OpenFile(filepath.Join(dir, "log.dat"), os.O_APPEND|os.O_WRONLY, 0)
						if err != nil {
							t.Fatal(err)
						}
						_, we := f.Write([]byte{1, 2, 3})
						if err := errors.Join(we, f.Close()); err != nil {
							t.Fatal(err)
						}
					}
					path := filepath.Join(dir, "snapshots", state.SnapshotID, "state.bin")
					if scenario == "missing" {
						if err := os.Remove(path); err != nil {
							t.Fatal(err)
						}
					}
					if scenario == "corrupt" {
						if err := os.WriteFile(path, []byte("corrupt"), 0o600); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			before := recoveryTestFiles(t, dir)
			got, err := InspectRecoverySource(dir)
			if (err == nil) != (scenario == "valid") {
				t.Fatalf("scenario=%s state=%+v error=%v", scenario, got, err)
			}
			if err == nil {
				if got.State.LastSnapshotIndex != 4 || len(got.Files) != 3 {
					t.Fatalf("wrong recovery basis: %+v", got)
				}
				requireSameEntries(t, got.Entries, cleanupSuffix(4))
			}
			if !reflect.DeepEqual(before, recoveryTestFiles(t, dir)) {
				t.Fatal("inspection modified source")
			}
		})
	}
}

func recoveryTestFiles(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	files := make(map[string][]byte)
	err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		files[path] = data
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

type recoveryFailFile struct {
	*os.File
	phase string
	order *[]string
}

func (f *recoveryFailFile) Write(p []byte) (int, error) {
	*f.order = append(*f.order, "write")
	if f.phase == "write" {
		return 0, io.ErrShortWrite
	}
	return f.File.Write(p)
}
func (f *recoveryFailFile) Sync() error {
	*f.order = append(*f.order, "sync")
	if f.phase == "sync" {
		return errors.New("injected manifest sync failure")
	}
	return f.File.Sync()
}
func (f *recoveryFailFile) Close() error {
	*f.order = append(*f.order, "close")
	err := f.File.Close()
	if f.phase == "close" {
		return errors.Join(err, errors.New("injected manifest close failure"))
	}
	return err
}

func TestRecoveryManifestBarriers(t *testing.T) {
	for _, phase := range []string{"create", "write", "sync", "close", "parent", "success"} {
		t.Run(phase, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "manifest.json")
			var order []string
			ops := recoveryManifestOps{create: func(path string) (recoveryManifestFile, error) {
				order = append(order, "create")
				if phase == "create" {
					return nil, errors.New("injected manifest create failure")
				}
				f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
				if err != nil {
					return nil, err
				}
				return &recoveryFailFile{f, phase, &order}, nil
			}, syncDir: func(dir string) error {
				order = append(order, "parent")
				if phase == "parent" {
					return errors.New("injected manifest parent sync failure")
				}
				return syncStorageDir(dir)
			}}
			got, err := publishRecoveryManifest(path, []byte("manifest"), ops)
			if (err == nil) != (phase == "success") || err != nil && got != "" {
				t.Fatalf("path=%s err=%v order=%v", got, err, order)
			}
			if phase == "success" {
				if !reflect.DeepEqual(order, []string{"create", "write", "sync", "close", "parent"}) {
					t.Fatal(order)
				}
				data, e := os.ReadFile(path)
				if e != nil || !bytes.Equal(data, []byte("manifest")) {
					t.Fatalf("data=%q error=%v", data, e)
				}
			}
			t.Logf("phase=%s order=%v success=%t", phase, order, err == nil)
		})
	}
	fs := NewFileStorage(t.TempDir())
	path, err := fs.PublishRecoveryManifest("id", []byte("first"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Remove(path); err != nil {
			t.Error(err)
		}
	})
	if _, err := fs.PublishRecoveryManifest("id", []byte("second")); !errors.Is(err, os.ErrExist) {
		t.Fatalf("existing manifest replaced: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "first" {
		t.Fatalf("manifest changed: %s %v", data, err)
	}
}

type recoverySyncGate struct {
	*os.File
	entered, release chan struct{}
}

func (f *recoverySyncGate) Sync() error {
	close(f.entered)
	<-f.release
	return f.File.Sync()
}

func TestRecoveryManifestSyncWaits(t *testing.T) {
	for _, phase := range []string{"file", "parent"} {
		t.Run(phase, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			defer once.Do(func() { close(release) })
			ops := recoveryManifestOps{
				create: func(path string) (recoveryManifestFile, error) {
					f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
					if err != nil {
						return nil, err
					}
					if phase == "file" {
						return &recoverySyncGate{f, entered, release}, nil
					}
					return f, nil
				},
				syncDir: func(path string) error {
					if phase == "parent" {
						close(entered)
						<-release
					}
					return syncStorageDir(path)
				},
			}
			path := filepath.Join(t.TempDir(), "manifest.json")
			done := make(chan error, 1)
			go func() { _, err := publishRecoveryManifest(path, []byte("manifest"), ops); done <- err }()
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("manifest sync barrier not reached")
			}
			select {
			case err := <-done:
				t.Fatalf("manifest returned before sync: %v", err)
			default:
			}
			once.Do(func() { close(release) })
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("manifest sync did not finish")
			}
		})
	}
}
