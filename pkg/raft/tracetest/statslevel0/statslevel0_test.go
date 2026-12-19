// Package statslevel0_test проверяет вывод периодической статистики
// при уровне трассировки 0. Тесты с включённым и выключенным выводом
// выполняются последовательно в одном процессе.
package statslevel0_test

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

// traceLevel задаёт уровень трассировки для всех тестов пакета.
// SetTrace допускает только одну успешную настройку на процесс.
const traceLevel = 0

// statsWaitBudget ограничивает время ожидания вывода статистики.
// В него входят секундный период сбора и запас на выполнение горутин.
const statsWaitBudget = 5 * time.Second

// statsDisabledWindow задаёт время проверки, что при отключённом выводе
// статистики поток os.Stdout остаётся пустым.
const statsDisabledWindow = 2 * time.Second

// TestMain настраивает трассировку до создания первого ConsensusModule.
func TestMain(m *testing.M) {
	if err := raft.SetTrace(raft.TraceConfig{Level: traceLevel}); err != nil {
		_, _ = os.Stderr.WriteString("raft: trace configuration failed: " + err.Error() + "\n")
		os.Exit(1)
	}
	os.Exit(m.Run())
}

// captureStdout перенаправляет os.Stdout во временный файл и возвращает
// путь к нему. При каждом выводе статистики используется текущий os.Stdout.
// Тест восстанавливает поток до проверки утечек горутин.
func captureStdout(t *testing.T) string {
	t.Helper()
	f, err := os.CreateTemp("", "raft-statslevel0-*.log")
	if err != nil {
		t.Fatal(err)
	}
	path := f.Name()
	original := os.Stdout
	os.Stdout = f
	t.Cleanup(func() {
		os.Stdout = original
		_ = f.Close()
		_ = os.Remove(path)
	})
	return path
}

// newStatsServer запускает один узел Raft без соседей.
// Параметр disabled задаёт значение raft.Config.DisableStatsOutput.
func newStatsServer(t *testing.T, disabled bool) *raft.Server {
	t.Helper()
	commitCh := make(chan raft.CommitEntry)
	readerDone := make(chan any)
	go func() {
		defer close(readerDone)
		for range commitCh {
		}
	}()

	transport, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{}, 0)
	if err != nil {
		t.Fatalf("NewTCPTransport: %v", err)
	}
	ready := make(chan any)
	srv := raft.New(&raft.Config{
		DisableStatsOutput: disabled,
		Fsm:                raft.NewCommitChannelFSM(commitCh),
		PeerIds:            []int{},
		ServerID:           1,
		Storage:            store.NewMapStorage(),
		Transport:          transport,
	}, ready)
	srv.Serve()
	t.Cleanup(func() {
		srv.Shutdown()
		close(commitCh)
		<-readerDone
	})
	close(ready)
	return srv
}

// TestStatsOutputEnabled проверяет вывод статистики в os.Stdout по трём
// фрагментам отчёта — AE= для задержек, ISsent= для счётчиков Raft
// и "Schema":2 для статистики сохранения данных PersistV2.
func TestStatsOutputEnabled(t *testing.T) {
	t.Cleanup(leaktest.CheckTimeout(t, raft.LeaktestBudget))
	path := captureStdout(t)
	newStatsServer(t, false)

	deadline := time.Now().Add(statsWaitBudget)
	for {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		text := string(data)
		if strings.Contains(text, "AE=") &&
			strings.Contains(text, "ISsent=") &&
			strings.Contains(text, `"Schema":2`) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("за %v не появились три строки отчёта: %q", statsWaitBudget, text)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestStatsOutputDisabled проверяет, что при DisableStatsOutput == true
// за время наблюдения в os.Stdout не записано ни одного байта.
func TestStatsOutputDisabled(t *testing.T) {
	t.Cleanup(leaktest.CheckTimeout(t, raft.LeaktestBudget))
	path := captureStdout(t)
	newStatsServer(t, true)

	time.Sleep(statsDisabledWindow)

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) != 0 {
		t.Fatalf("выключенный вывод написал строки: %q", data)
	}
}
