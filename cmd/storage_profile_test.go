package main

import (
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/vskurikhin/raft/internal/config"
)

const legacyProcessMarker = "RAFT_CMD_TEST_LEGACY_PROCESS"

func legacyStarter(values *config.Values) (func(), error) {
	log.Print("test storage profile: LEGACY")
	return runWithStorageMode(values, false)
}

func legacyProcessEnv() []string {
	env := make([]string, 0, len(os.Environ())+1)
	for _, value := range os.Environ() {
		if !strings.HasPrefix(value, legacyProcessMarker+"=") {
			env = append(env, value)
		}
	}
	return append(env, legacyProcessMarker+"=1")
}

// runLegacyProcess проверяет каталог данных и локальные адреса HTTP и RPC,
// затем запускает тестовый узел без требования атомарного хранения.
func runLegacyProcess() {
	required := map[string]string{"data-dir": "", "http-addr": "", "rpc-addr": ""}
	for i, arg := range os.Args[1:] {
		name, value, hasValue := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if _, ok := required[name]; !ok {
			continue
		}
		if !hasValue && i+2 < len(os.Args) {
			value = os.Args[i+2]
		}
		required[name] = value
	}
	for _, name := range []string{"data-dir", "http-addr", "rpc-addr"} {
		value := required[name]
		if value == "" {
			log.Fatalf("legacy test helper requires explicit nonempty -%s", name)
		}
		if name == "data-dir" {
			continue
		}
		address, err := net.ResolveTCPAddr("tcp", value)
		if err != nil || !address.IP.IsLoopback() || address.Port == 0 {
			log.Fatalf("legacy test helper requires loopback address with nonzero port: -%s", name)
		}
	}
	mainUsing(func() error { return runUsing(legacyStarter) })
}

// waitForProcess вызывает Wait в отдельной горутине и возвращает
// канал результата. При завершении теста останавливает ещё работающий
// процесс и дожидается возврата из Wait.
func waitForProcess(t *testing.T, proc *exec.Cmd) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	finished := make(chan struct{})
	go func() { done <- proc.Wait(); close(finished) }()
	t.Cleanup(func() {
		select {
		case <-finished:
		default:
			_ = proc.Process.Kill()
			<-finished
		}
	})
	return done
}

func expectProcessFailure(t *testing.T, proc *exec.Cmd, reason string) string {
	t.Helper()
	var output traceStderr
	proc.Stdout, proc.Stderr = &output, &output
	if err := proc.Start(); err != nil {
		t.Fatal(err)
	}
	done := waitForProcess(t, proc)
	select {
	case err := <-done:
		if err == nil || !strings.Contains(output.String(), reason) {
			t.Fatalf("expected failure containing %q, got %v: %s", reason, err, output.String())
		}
	case <-time.After(traceSubprocessShutdown):
		_ = proc.Process.Kill()
		<-done
		t.Fatalf("process did not reject startup within %v: %s", traceSubprocessShutdown, output.String())
	}
	return output.String()
}

func buildAtomicNode(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	binary := filepath.Join(dir, "raftkv")
	args := []string{"build", "-o", binary}
	// Дочерняя программа получает тот же режим race, что и тестовый процесс.
	info, ok := debug.ReadBuildInfo()
	if !ok {
		t.Fatal("test build information is unavailable")
	}
	for _, setting := range info.Settings {
		if setting.Key == "-race" && setting.Value == "true" {
			args = append(args, "-race")
		}
	}
	args = append(args, ".")
	t.Logf("production build command: go %s", strings.Join(args, " "))
	if output, err := exec.Command("go", args...).CombinedOutput(); err != nil {
		t.Fatalf("build raftkv: %v: %s", err, output)
	}

	return binary
}

func TestRunWithAtomicSnapshotsStarted(t *testing.T) {
	checkTraceSigtermShutdown(t, buildAtomicNode(t), false)
}

func assertNoListener(t *testing.T, address string) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", address, 200*time.Millisecond)
	if err == nil {
		_ = conn.Close()
		t.Fatalf("unexpected listener at %s", address)
	}
}

func TestLegacyProcessRejectsMissingParameters(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	proc := exec.Command(binary, "-trace-cm-log-file="+filepath.Join(dir, "cm.trace"),
		"-trace-kv-log-file="+filepath.Join(dir, "kv.trace"))
	proc.Dir = dir
	proc.Env = legacyProcessEnv()
	output := expectProcessFailure(t, proc, "legacy test helper requires explicit nonempty -data-dir")
	if strings.Contains(output, "test storage profile: LEGACY") || strings.Contains(output, "raftkv: TCP timeouts:") {
		t.Fatalf("node startup reached with missing parameters: %s", output)
	}
	if _, err := os.Stat(filepath.Join(dir, "data")); !os.IsNotExist(err) {
		t.Fatalf("unexpected default data directory: %v", err)
	}
}
