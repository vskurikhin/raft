package store

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/raft/contract"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

func restartState(snapshot bool) (contract.PersistentState, []contract.LogEntry) {
	if snapshot {
		return recoverySnapshotState()
	}
	s := initialAtomicState()
	s.CurrentTerm = 3
	s.VotedFor = 2
	return s, []contract.LogEntry{{Index: 0, Term: 2, Type: contract.LogCommand, Data: []byte("retained")}}
}

func TestAtomicRestartKill(t *testing.T) {
	if os.Getenv("RAFT_ATOMIC_RESTART_CHILD") == "1" {
		runAtomicRestartChild(t)
		return
	}
	for _, snapshot := range []bool{false, true} {
		for _, phase := range []string{"before-sync", "after-store"} {
			t.Run(fmt.Sprintf("snapshot_%t_%s", snapshot, phase), func(t *testing.T) {
				dir := t.TempDir()
				old, entries := restartState(snapshot)
				fs := NewFileStorage(dir)
				fs.StoreState(contract.StateWrite{State: old, Mode: contract.ReplaceLog, Entries: entries})
				original, err := os.ReadFile(filepath.Join(dir, _logFileName))
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAtomicRestartKill$")
				for _, value := range os.Environ() {
					if !strings.HasPrefix(value, "RAFT_ATOMIC_RESTART_") {
						cmd.Env = append(cmd.Env, value)
					}
				}
				cmd.Env = append(cmd.Env, "RAFT_ATOMIC_RESTART_CHILD=1", "RAFT_ATOMIC_RESTART_DIR="+dir, "RAFT_ATOMIC_RESTART_PHASE="+phase)
				stdin, err := cmd.StdinPipe()
				if err != nil {
					t.Fatal(err)
				}
				stdout, err := cmd.StdoutPipe()
				if err != nil {
					t.Fatal(err)
				}
				var stderr bytes.Buffer
				cmd.Stderr = &stderr
				if err := cmd.Start(); err != nil {
					t.Fatal(err)
				}
				waited := false
				defer func() {
					if !waited {
						_ = cmd.Process.Kill()
						_ = cmd.Wait()
					}
					_ = stdin.Close()
				}()
				scanner := bufio.NewScanner(stdout)
				var lines []string
				reached := false
				for scanner.Scan() {
					lines = append(lines, scanner.Text())
					if scanner.Text() == "phase="+phase {
						reached = true
						break
					}
				}
				if !reached {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
					waited = true
					t.Fatalf("phase missing: stdout=%v stderr=%s read=%v", lines, stderr.String(), scanner.Err())
				}
				if err := cmd.Process.Kill(); err != nil {
					t.Fatal(err)
				}
				waitErr := cmd.Wait()
				waited = true
				if waitErr == nil {
					t.Fatal("child exited without kill")
				}
				var exit *exec.ExitError
				if !errors.As(waitErr, &exit) {
					t.Fatal(waitErr)
				}
				status, ok := exit.Sys().(syscall.WaitStatus)
				if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
					t.Fatalf("unexpected process outcome: %v", waitErr)
				}
				raw, err := os.ReadFile(filepath.Join(dir, _logFileName))
				if err != nil {
					t.Fatal(err)
				}
				next := old
				next.CurrentTerm++
				next.VotedFor = 99
				want := next
				// В сценарии до Sync полный пакет уже записан и остаётся в кэше ОС.
				assertAtomicState(t, NewFileStorage(dir), want, entries)
				assertAtomicState(t, NewFileStorage(dir), want, entries)
				if !bytes.HasPrefix(raw, original) {
					t.Fatal("durable prefix changed")
				}
				t.Logf("phase=%s stdout=%q stderr=%q rc=%d signal=%s bytes_before=%d bytes_after=%d X=%+v", phase, strings.Join(lines, "\n"), stderr.String(), exit.ExitCode(), status.Signal(), len(original), len(raw), want)
				if !snapshot && phase == "before-sync" {
					assertRecoveredRPCSurvivesModelCrash(t, original, raw, want, entries)
				}
			})
		}
	}
}

func runAtomicRestartChild(t *testing.T) {
	t.Helper()
	dir := os.Getenv("RAFT_ATOMIC_RESTART_DIR")
	phase := os.Getenv("RAFT_ATOMIC_RESTART_PHASE")
	if dir == "" {
		t.Fatal("child requires data directory")
	}
	fs := NewFileStorage(dir)
	state, _, err := fs.LoadState()
	if err != nil {
		t.Fatal(err)
	}
	wait := func() {
		if _, err := fmt.Fprintln(os.Stdout, "phase="+phase); err != nil {
			t.Fatal(err)
		}
		var b [1]byte
		if _, err := os.Stdin.Read(b[:]); err != nil {
			t.Fatal(err)
		}
		t.Fatal("unexpected child release")
	}
	if phase == "before-sync" {
		fs.write.syncFile = func(writeAtFile) error { wait(); return errors.New("unreachable") }
	}
	state.CurrentTerm++
	state.VotedFor = 99
	fs.StoreState(contract.StateWrite{State: state, Mode: contract.KeepLog})
	if phase != "after-store" {
		t.Fatal("unknown phase")
	}
	wait()
}

func assertRecoveredRPCSurvivesModelCrash(t *testing.T, old, visible []byte, want contract.PersistentState, entries []contract.LogEntry) {
	t.Helper()
	const dir = "/data"
	path := filepath.Join(dir, _logFileName)
	m := newJournalMedium()
	m.seedLog(dir, old)
	m.staging[path] = bytes.Clone(visible)
	read := m.readSeam()
	read.openRegular = func(_, name string) (readFile, int64, error) {
		raw := m.staging[filepath.Join(dir, name)]
		return &probeReadFile{data: raw}, int64(len(raw)), nil
	}
	write := m.writeSeam()
	write.openLog = func(_, name string) (writeAtFile, int64, error) {
		if err := m.step("openLog"); err != nil {
			return nil, 0, err
		}
		full := filepath.Join(dir, name)
		return &journalFile{medium: m, name: full}, int64(len(m.staging[full])), nil
	}
	fs := newFileStorage(dir, write, read)
	if err := fs.loadAll(); err != nil {
		t.Fatal(err)
	}
	receiver := transp.NewInmemTransport("restart-follower")
	sender := transp.NewInmemTransport("restart-leader")
	sender.Connect(1, receiver)
	ready := make(chan any)
	cm := raft.NewConsensusModule(1, []int{2, 99}, receiver, fs, raft.NewCommitChannelFSM(make(chan raft.CommitEntry, 1)), ready)
	stopped := false
	defer func() {
		if !stopped {
			close(ready)
			cm.Stop()
		}
		sender.Close()
		receiver.Close()
	}()
	if !bytes.Equal(m.files[path], visible) {
		t.Fatal("constructor did not stabilize recovered packet")
	}
	before := append([]string(nil), m.trace...)
	last := entries[len(entries)-1]
	reply, err := sender.AppendEntries(1, contract.AppendEntriesArgs{RPCHeader: contract.RPCHeader{ProtocolVersion: contract.ProtocolVersion, ServerID: 99}, Term: want.CurrentTerm, LeaderID: 99, PrevLogIndex: last.Index, PrevLogTerm: last.Term, LeaderCommit: -1})
	if err != nil || !reply.Success || reply.Term != want.CurrentTerm {
		t.Fatalf("reply not received: %+v %v", reply, err)
	}
	if !reflect.DeepEqual(before, m.trace) {
		t.Fatalf("unchanged RPC performed storage IO: before=%v after=%v", before, m.trace)
	}
	// Полученный ответ предшествует второму сбою: незакреплённые байты теряются.
	m.crash()
	close(ready)
	cm.Stop()
	stopped = true
	restartRecoveryMedium(m)
	assertAtomicState(t, openAtomicMedium(t, m), want, entries)
	t.Logf("startup_ops=%v received_reply=%+v second_model_crash=PASS X=%+v", before, reply, want)
}

func TestAtomicRestartThresholdWithSnapshot(t *testing.T) {
	m := newJournalMedium()
	fs := openAtomicMedium(t, m)
	state, entries := recoverySnapshotState()
	fs.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog, Entries: entries})
	for i := 0; i < atomicStateLimit; i++ {
		state.CurrentTerm++
		fs.StoreState(contract.StateWrite{State: state, Mode: contract.KeepLog})
	}
	fs = openAtomicMedium(t, m)
	assertAtomicState(t, fs, state, entries)
	if fs.statePackets != atomicStateLimit {
		t.Fatalf("restored State count=%d", fs.statePackets)
	}
	m.trace = nil
	state.CurrentTerm++
	fs.StoreState(contract.StateWrite{State: state, Mode: contract.KeepLog})
	expected := []string{"createTmp", "writeHeader", "writePayload", "syncFile", "closeFile", "rename", "syncDir"}
	if !reflect.DeepEqual(m.trace, expected) {
		t.Fatalf("expected Base operations: %v", m.trace)
	}
	scan, err := scanAtomicFile(m.files[filepath.Join("/data", _logFileName)])
	if err != nil || scan.states != 0 {
		t.Fatalf("Base not published: %+v %v", scan, err)
	}
	m.crash()
	restartRecoveryMedium(m)
	assertAtomicState(t, openAtomicMedium(t, m), state, entries)
}

func TestAtomicRestartMigrationENOSPC(t *testing.T) {
	for _, point := range []string{"backup-create", "backup-write", "wal-create", "wal-write"} {
		t.Run(point, func(t *testing.T) {
			dir, state, entries := upgradeFixture(t, true)
			before := upgradeTree(t, dir)
			w := defaultWriteSeam()
			base := w
			failPath := func(path string) bool {
				backup := strings.Contains(path, upgradeBackup)
				return (strings.HasPrefix(point, "backup") && backup) || (strings.HasPrefix(point, "wal") && strings.HasSuffix(path, _logFileName+_tmpSuffix))
			}
			w.createTmp = func(d, n string) (writeAtFile, error) {
				if strings.HasSuffix(point, "create") && failPath(n) {
					return nil, syscall.ENOSPC
				}
				return base.createTmp(d, n)
			}
			w.writeLog = func(f writeAtFile, b []byte, off int64) error {
				if strings.HasSuffix(point, "write") && failPath(f.(*os.File).Name()) {
					return syscall.ENOSPC
				}
				return base.writeLog(f, b, off)
			}
			w.writePayload = func(f writeAtFile, b []byte) error {
				if point == "wal-write" {
					return syscall.ENOSPC
				}
				return base.writePayload(f, b)
			}
			if err := upgradeFileStorageV3(dir, nil, w); !errors.Is(err, syscall.ENOSPC) {
				t.Fatalf("expected ENOSPC: %v", err)
			}
			for name, want := range before {
				got, err := os.ReadFile(filepath.Join(dir, name))
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("source lost: %s %v", name, err)
				}
			}
			err := UpgradeFileStorageV3(dir, nil)
			if point == "backup-write" {
				if err == nil {
					t.Fatal("unreadable intent accepted")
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

// Сохранённый декодер версии 3 отклоняет журнал версии 4 проверкой заголовка, не изменяя файл.
func TestAtomicRestartOldDecoderRejectsV4(t *testing.T) {
	dir := t.TempDir()
	state, entries := restartState(true)
	fs := NewFileStorage(dir)
	fs.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog, Entries: entries})
	path := filepath.Join(dir, _logFileName)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	_, decodeErr := scanLogFile(before)
	if !errors.Is(decodeErr, errLogCorrupt) || !strings.Contains(decodeErr.Error(), "unsupported log version 4") {
		t.Fatalf("old decoder accepted v4 or returned unrelated error: %v", decodeErr)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("old decoder changed active journal")
	}
	assertAtomicState(t, NewFileStorage(dir), state, entries)
	t.Logf("v3 decoder rejected v4 before writes: %v", decodeErr)
}

func TestAtomicRestartStaleScalars(t *testing.T) {
	dir := t.TempDir()
	archiveDir := t.TempDir()
	legacy := NewFileStorage(archiveDir)
	for _, key := range []string{stateTermKey, stateVoteKey, stateSnapshotIndexKey, stateSnapshotTermKey, "application"} {
		legacy.Set(key, gobEncode(t, 0))
	}
	state, entries := restartState(true)
	fs := NewFileStorage(dir)
	fs.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog, Entries: entries})
	for name, raw := range upgradeTree(t, archiveDir) {
		if err := os.WriteFile(filepath.Join(dir, name), raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		recovered := NewFileStorage(dir)
		assertAtomicState(t, recovered, state, entries)
		got, ok := recovered.Get("application")
		if !ok || !bytes.Equal(got, gobEncode(t, 0)) {
			t.Fatal("application value lost")
		}
	}
}
