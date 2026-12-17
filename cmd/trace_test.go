package main

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/store"
)

// traceSubprocessStartup — предельное время ожидания успешного старта
// дочернего узла (открытие HTTP-порта).
const traceSubprocessStartup = 10 * time.Second

// traceSubprocessShutdown — предельное время штатного завершения узла
// после SIGTERM.
const traceSubprocessShutdown = 10 * time.Second

// traceSubprocessPoll — интервал опроса готовности HTTP-порта.
const traceSubprocessPoll = 20 * time.Millisecond

// traceStderr позволяет тесту читать сообщения об ошибках дочернего
// процесса, пока os/exec записывает их из другой горутины.
type traceStderr struct {
	mu sync.Mutex
	b  bytes.Buffer
}

// Write принимает порцию вывода процесса.
func (s *traceStderr) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

// String возвращает накопленный вывод.
func (s *traceStderr) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// TestTraceSigtermShutdownLegacyHelper запускает узел без требования
// атомарного хранения, дожидается ответа HTTP и отправляет SIGTERM.
// Проверяет код выхода 0 и наличие CM.Stop в последней строке трассировки.
func TestTraceSigtermShutdownLegacyHelper(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	checkTraceSigtermShutdown(t, binary, true)
}

func TestTraceSigtermShutdown(t *testing.T) {
	checkTraceSigtermShutdown(t, buildAtomicNode(t), false)
}

func checkTraceSigtermShutdown(t *testing.T, binary string, legacy bool) {
	t.Helper()
	dir := t.TempDir()
	httpAddr := freeTCPAddr(t)
	rpcAddr := freeTCPAddr(t)
	tracePath := filepath.Join(dir, "cm.trace")
	proc := exec.Command(binary,
		"-number=1",
		"-http-addr="+httpAddr,
		"-rpc-addr="+rpcAddr,
		"-data-dir="+filepath.Join(dir, "data"),
		"-trace-log-level=1",
		"-trace-cm-log-file="+tracePath,
	)
	// Производственный исполняемый файл игнорирует маркер тестового профиля.
	proc.Env = legacyProcessEnv()
	var stderr traceStderr
	proc.Stdout = io.Discard
	proc.Stderr = &stderr
	if err := proc.Start(); err != nil {
		t.Fatalf("start raftkv: %v", err)
	}
	done := waitForProcess(t, proc)

	// Успешный старт: HTTP-порт принимает соединения.
	waitTCPReady(t, httpAddr, traceSubprocessStartup)
	if !legacy {
		deadline := time.Now().Add(traceSubprocessStartup)
		for {
			info, err := os.Stat(filepath.Join(dir, "data", "log.dat"))
			if err == nil && info.Size() > 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("atomic WAL was not created: %v: %s", err, stderr.String())
			}
			time.Sleep(traceSubprocessPoll)
		}
	}

	if err := proc.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("node exited with error: %v\nstderr: %s", err, stderr.String())
		}
	case <-time.After(traceSubprocessShutdown):
		_ = proc.Process.Kill()
		<-done
		t.Fatalf("node did not exit after SIGTERM within %v\nstderr: %s", traceSubprocessShutdown, stderr.String())
	}

	if !legacy {
		storage := store.NewFileStorage(filepath.Join(dir, "data"))
		_, _, loadErr := storage.LoadState()
		if loadErr != nil {
			t.Fatalf("production node did not write atomic state: %v", loadErr)
		}
	}
	data, err := os.ReadFile(tracePath)
	if err != nil {
		t.Fatalf("read trace file: %v", err)
	}
	text := strings.TrimRight(string(data), "\n")
	if text == "" {
		t.Fatal("trace file is empty after shutdown")
	}
	lines := strings.Split(text, "\n")
	last := lines[len(lines)-1]
	if !strings.Contains(last, "CM.Stop called / becomes Dead") {
		t.Fatalf("final trace line %q does not contain CM.Stop", last)
	}
}

// freeTCPAddr возвращает адрес 127.0.0.1 с портом, выделенным системой.
// Перед возвратом порт освобождается.
func freeTCPAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("find free port: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	return addr
}

// waitTCPReady ожидает ответа HTTP с ограничением времени.
func waitTCPReady(t *testing.T, addr string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	client := &http.Client{Timeout: 200 * time.Millisecond}
	for {
		response, err := client.Get("http://" + addr + "/")
		if err == nil {
			_ = response.Body.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("HTTP port %s did not open within %v", addr, timeout)
		}
		time.Sleep(traceSubprocessPoll)
	}
}
