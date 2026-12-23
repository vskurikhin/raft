package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/store"
)

type crashProcessStorage struct {
	*store.FileStorage
	gate func(string)
}

func (s *crashProcessStorage) StoreState(w StateWrite) LogWriteResult {
	s.gate("before-wal")
	r := s.FileStorage.StoreState(w)
	s.gate("after-wal")
	return r
}

type crashProcessSink struct {
	SnapshotSink
	gate func(string)
}

func (s *crashProcessSink) Close() error {
	if err := s.SnapshotSink.Close(); err != nil {
		return err
	}
	s.gate("after-publication")
	return nil
}

type crashProcessSnapshots struct {
	*store.FileSnapshot
	gate func(string)
}

func (s *crashProcessSnapshots) ReapSnapshots(id string) error {
	s.gate("before-cleanup")
	if err := s.FileSnapshot.ReapSnapshots(id); err != nil {
		return err
	}
	s.gate("after-cleanup")
	return nil
}

type crashProcessFSM struct {
	*snapshotTestFSM
	gate func(string)
}

func (f *crashProcessFSM) Restore(r io.ReadCloser) error {
	f.gate("before-restore")
	if err := f.snapshotTestFSM.Restore(r); err != nil {
		return err
	}
	f.gate("after-restore")
	return nil
}

func snapshotCrashChild(t *testing.T, mode string) {
	t.Helper()
	dir, marker, phase := os.Getenv("RAFT_CRASH_DIR"), os.Getenv("RAFT_CRASH_MARKER"), os.Getenv("RAFT_CRASH_PHASE")
	if dir == "" || marker == "" {
		t.Fatal("missing child temporary paths")
	}
	backend := store.NewFileStorage(dir)
	files, err := store.NewFileSnapshot(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	id, armed := "", mode == "restart"
	gate := func(point string) {
		if !armed || point != phase {
			return
		}
		data, err := json.Marshal(map[string]string{"phase": point, "snapshot_id": id})
		if err != nil {
			t.Fatal(err)
		}
		fmt.Printf("kill barrier reached: %s snapshot=%s\n", point, id)
		if err := os.WriteFile(marker, data, 0o600); err != nil {
			t.Fatal(err)
		}
		// Родитель завершает только этот дочерний процесс. Лимит команды
		// исключает оставшийся процесс, если родительская проверка прервана.
		<-time.After(30 * time.Second)
		t.Fatal("parent did not kill the child")
	}
	fsm := &crashProcessFSM{snapshotTestFSM: newSnapshotTestFSM(), gate: gate}
	cm, _ := newInstallSnapshotCM()
	cm.storage, cm.snapshotStore, cm.fsm = backend, files, fsm
	if err := cm.initStorage(true); err != nil {
		t.Fatal(err)
	}
	if fsm.getState("persisted") != "value" {
		t.Fatal("startup Restore lost state")
	}
	if mode == "restart" {
		fmt.Printf("recovered snapshot=%s boundary=%d suffix=%d value=%s\n", cm.cmState.snapshotMeta.ID, cm.cmState.lastSnapshotIndex, len(cm.cmState.log), fsm.getState("persisted"))
		return
	}
	state, _, err := backend.LoadState()
	if err != nil {
		t.Fatal(err)
	}
	// Noop не изменили FSM. Берём исходный поток: ID типов gob назначаются
	// внутри процесса, поэтому повторное кодирование в ребёнке не обязано
	// совпадать побайтно с потоком, созданным родителем.
	_, reader, err := files.Open(state.SnapshotID)
	if err != nil {
		t.Fatal(err)
	}
	data, readErr := io.ReadAll(reader)
	closeErr := reader.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		t.Fatal(err)
	}
	storage := &crashProcessStorage{FileStorage: backend, gate: gate}
	snaps := &crashProcessSnapshots{FileSnapshot: files, gate: gate}
	cm.storage, cm.atomicStorage, cm.snapshotStore, cm.managedSnapshots = storage, storage, snaps, snaps
	sink := &crashProcessSink{SnapshotSink: cleanupSink(t, files, 12, state.SnapshotConfiguration, data), gate: gate}
	id, armed = sink.ID(), true
	if mode == "install" {
		startSnapshotSetFSM(t, cm)
		result := cm.publishInstalledSnapshot(sink, installSnapshotRequest(1, 12, 2, data), state.SnapshotConfiguration)
		if result.err != nil || !result.success {
			t.Fatalf("Install failed: %+v", result)
		}
	} else {
		// Записи 11 и 12 — уже применённые Noop, поэтому данные FSM прежние.
		cm.cmState.commitIndex, cm.cmState.lastApplied, cm.cmState.fsmAppliedIndex = 12, 12, 12
		if err := cm.publishLocalSnapshot(sink, &reqSnapshotFuture{index: 12, term: 2, configuration: state.SnapshotConfiguration}); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("requested kill barrier not reached")
}

func runSnapshotCrashChild(t *testing.T, dir, mode, phase, artifacts string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	marker := filepath.Join(t.TempDir(), "barrier.json")
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSnapshotProcessKillRestart$", "-test.v")
	cmd.Env = append(os.Environ(), "RAFT_CRASH_CHILD="+mode, "RAFT_CRASH_DIR="+dir, "RAFT_CRASH_PHASE="+phase, "RAFT_CRASH_MARKER="+marker)
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	var result error
	var barrier map[string]string
	if phase != "" {
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		waiting := true
		for waiting {
			select {
			case result = <-done:
				t.Fatalf("child exited before barrier: %v output=%s", result, &output)
			case <-ticker.C:
				data, err := os.ReadFile(marker)
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				if err != nil {
					cancel()
					<-done
					t.Fatal(err)
				}
				if err := json.Unmarshal(data, &barrier); err != nil {
					continue
				}
				if err := cmd.Process.Kill(); err != nil {
					cancel()
					<-done
					t.Fatal(err)
				}
				result = <-done
				waiting = false
			}
		}
		var exit *exec.ExitError
		if !errors.As(result, &exit) {
			t.Fatalf("kill result=%v output=%s", result, &output)
		}
		status, ok := exit.Sys().(syscall.WaitStatus)
		if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL || barrier["phase"] != phase {
			t.Fatalf("unexpected kill result=%v barrier=%v", result, barrier)
		}
	} else {
		result = <-done
		if result != nil {
			t.Fatalf("restart failed: %v output=%s", result, &output)
		}
	}
	if artifacts != "" {
		if err := os.MkdirAll(artifacts, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(artifacts, "child.log"), output.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(artifacts, "child.rc"), []byte(fmt.Sprintf("exit_code=%d result=%v\n", cmd.ProcessState.ExitCode(), result)), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.CopyFS(filepath.Join(artifacts, "files"), os.DirFS(dir)); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("mode=%s phase=%s result=%v child_output=%s", mode, phase, result, &output)
	return barrier["snapshot_id"]
}

func TestSnapshotProcessKillRestart(t *testing.T) {
	if mode := os.Getenv("RAFT_CRASH_CHILD"); mode != "" {
		snapshotCrashChild(t, mode)
		return
	}
	for _, mode := range []string{"local", "install"} {
		phases := []string{"after-publication", "before-wal", "after-wal", "before-cleanup", "after-cleanup"}
		if mode == "install" {
			phases = append(phases, "before-restore", "after-restore")
		}
		for _, phase := range phases {
			t.Run(mode+"/"+phase, func(t *testing.T) {
				_, backend, _, dir, data := cleanupFileCM(t, 1)
				old, suffix, err := backend.LoadState()
				if err != nil {
					t.Fatal(err)
				}
				artifact := func(step string) string {
					if root := os.Getenv("RAFT_SNAPSHOT_CRASH_ARTIFACTS"); root != "" {
						return filepath.Join(root, t.Name(), step)
					}
					return ""
				}
				id := runSnapshotCrashChild(t, dir, mode, phase, artifact("first-kill"))
				want := old
				if phase != "after-publication" && phase != "before-wal" {
					want.SnapshotID, want.LastSnapshotIndex = id, 12
					if mode == "install" {
						suffix = suffix[2:]
					} else {
						suffix = suffix[1:]
					}
				}
				assertCleanupFileSet(t, dir, want, suffix, data)
				for _, restartPhase := range []string{"before-restore", "after-restore"} {
					runSnapshotCrashChild(t, dir, "restart", restartPhase, artifact(restartPhase))
					assertCleanupFileSet(t, dir, want, suffix, data)
				}
				runSnapshotCrashChild(t, dir, "restart", "", artifact("recovered"))
				assertCleanupFileSet(t, dir, want, suffix, data)
				got, _, err := store.NewFileStorage(dir).LoadState()
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("repeated process restart changed X: %+v %v", got, err)
				}
			})
		}
	}
}
