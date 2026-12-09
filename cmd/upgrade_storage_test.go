package main

import (
	"bytes"
	"context"
	"encoding/gob"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

func TestUpgradeStorageCLI(t *testing.T) {
	dir := t.TempDir()
	binary := filepath.Join(dir, "raftkv")
	args := []string{"build", "-o", binary}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "-race" && setting.Value == "true" {
				args = append(args, "-race")
			}
		}
	}
	args = append(args, ".")
	if output, err := exec.Command("go", args...).CombinedOutput(); err != nil {
		t.Fatalf("build: %v: %s", err, output)
	}
	dataDir := filepath.Join(dir, "data")
	fs := store.NewFileStorage(dataDir)
	for key, value := range map[string]int{"currentTerm": 2, "votedFor": 1, "lastSnapshotIndex": -1, "lastSnapshotTerm": -1} {
		var data bytes.Buffer
		if err := gob.NewEncoder(&data).Encode(value); err != nil {
			t.Fatal(err)
		}
		fs.Set(key, data.Bytes())
	}
	fs.RewriteLog([]contract.LogEntry{{Index: 0, Term: 1, Type: contract.LogCommand, Data: []byte("command")}})
	before, err := os.ReadFile(filepath.Join(dataDir, "log.dat"))
	if err != nil {
		t.Fatal(err)
	}
	httpAddr, rpcAddr := freeTCPAddr(t), freeTCPAddr(t)
	common := []string{
		"-number=1", "-data-dir=" + dataDir, "-http-addr=" + httpAddr, "-rpc-addr=" + rpcAddr,
		"-trace-cm-log-file=" + filepath.Join(dir, "cm.trace"), "-trace-kv-log-file=" + filepath.Join(dir, "kv.trace"),
	}
	// Штатный запуск v3 не выполняет скрытую конвертацию.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, binary, common...).CombinedOutput()
	if err == nil || !strings.Contains(string(output), "legacy") {
		t.Fatalf("expected legacy rejection: %v: %s", err, output)
	}
	raw, err := os.ReadFile(filepath.Join(dataDir, "log.dat"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, before) {
		t.Fatal("normal startup changed v3")
	}
	for attempt := 0; attempt < 2; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		proc := exec.CommandContext(ctx, binary, append(common, "-upgrade-storage")...)
		output, err := proc.CombinedOutput()
		cancel()
		if err != nil {
			t.Fatalf("upgrade attempt %d: %v: %s", attempt, err, output)
		}
		assertNoListener(t, httpAddr)
		assertNoListener(t, rpcAddr)
	}
	state, entries, err := store.NewFileStorage(dataDir).LoadState()
	if err != nil || state.CurrentTerm != 2 || state.VotedFor != 1 || state.SnapshotID != "" || len(entries) != 1 || string(entries[0].Data) != "command" {
		t.Fatalf("migration result: %+v %+v %v", state, entries, err)
	}
	// После явной конвертации штатный atomic-узел запускается со снимками.
	proc := exec.Command(binary, common...)
	var startup traceStderr
	proc.Stdout, proc.Stderr = &startup, &startup
	if err := proc.Start(); err != nil {
		t.Fatal(err)
	}
	done := waitForProcess(t, proc)
	waitTCPReady(t, httpAddr, traceSubprocessStartup)
	if err := proc.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("converted node shutdown: %v: %s", err, startup.String())
		}
	case <-time.After(traceSubprocessShutdown):
		t.Fatal("converted node did not stop")
	}
	t.Logf("offline CLI v3/v4 retry, unchanged normal v3 startup and atomic startup verified; build=%v", args)
}
