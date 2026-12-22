package raft

import (
	"bytes"
	"encoding/gob"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

// gatedTestFSM позволяет тесту задерживать применение команд.
// Каждый вызов Apply ждёт отдельного разрешения из канала gate
// или сигнала остановки. Так тест может проверить, что индекс снимка
// учитывает только обработанные записи, даже если следующие уже
// переданы в очередь. Во время ожидания Apply не удерживает mu.
type gatedTestFSM struct {
	mu         sync.Mutex
	state      map[string]string
	maxApplied int
	entered    int
	gate       chan struct{}
	abort      chan struct{}
}

// gatedSnapshotState хранит копию состояния и наибольший индекс
// применённой записи. Тест сравнивает MaxApplied с индексом снимка.
type gatedSnapshotState struct {
	State      map[string]string
	MaxApplied int
}

// newGatedTestFSM задаёт ёмкость канала gate. Чтобы release
// не блокировал тест, канал должен вмещать все разрешения,
// которые тест выдаёт заранее.
func newGatedTestFSM(gateCapacity int) *gatedTestFSM {
	return &gatedTestFSM{
		state:      make(map[string]string),
		maxApplied: -1,
		gate:       make(chan struct{}, gateCapacity),
		abort:      make(chan struct{}),
	}
}

// abortApplies закрывает канал abort, чтобы при остановке узла
// Apply мог завершиться без разрешения из gate. Если Apply получает
// сигнал из abort, состояние остаётся прежним.
func (f *gatedTestFSM) abortApplies() {
	close(f.abort)
}

// release выдаёт разрешения на применение n записей.
func (f *gatedTestFSM) release(n int) {
	for i := 0; i < n; i++ {
		f.gate <- struct{}{}
	}
}

func (f *gatedTestFSM) Apply(log *LogEntry) any {
	f.mu.Lock()
	f.entered++
	f.mu.Unlock()

	select {
	case <-f.gate:
	case <-f.abort:
		return nil
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if cmd := log.Data; cmd != nil {
		if parts := strings.SplitN(string(cmd), "=", 2); len(parts) == 2 {
			f.state[parts[0]] = parts[1]
		}
	}
	if log.Index > f.maxApplied {
		f.maxApplied = log.Index
	}
	return nil
}

func (f *gatedTestFSM) Snapshot() (FSMSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	snap := gatedSnapshotState{
		State:      make(map[string]string, len(f.state)),
		MaxApplied: f.maxApplied,
	}
	for k, v := range f.state {
		snap.State[k] = v
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(snap); err != nil {
		return nil, err
	}
	return &testSnapshot{data: buf.Bytes()}, nil
}

func (f *gatedTestFSM) Restore(r io.ReadCloser) error {
	defer func() { _ = r.Close() }()
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	var snap gatedSnapshotState
	if err := gob.NewDecoder(bytes.NewBuffer(data)).Decode(&snap); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.state = snap.State
	if f.state == nil {
		f.state = make(map[string]string)
	}
	f.maxApplied = snap.MaxApplied
	return nil
}

// maxAppliedIndex возвращает максимальный индекс записи, применение
// которой к машине состояний завершилось.
func (f *gatedTestFSM) maxAppliedIndex() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.maxApplied
}

// enteredCount возвращает число вызовов Apply, включая те,
// которые ещё ждут разрешения на применение команды.
func (f *gatedTestFSM) enteredCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.entered
}

func (f *gatedTestFSM) getState(key string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state[key]
}

// gatedBatchingTestFSM реализует [BatchingFSM] для тех же сценариев,
// что и gatedTestFSM. Метод ApplyBatch вызывает Apply для каждой
// команды, поэтому тест управляет применением команд по одной.
type gatedBatchingTestFSM struct {
	*gatedTestFSM
}

func newGatedBatchingTestFSM(gateCapacity int) *gatedBatchingTestFSM {
	return &gatedBatchingTestFSM{gatedTestFSM: newGatedTestFSM(gateCapacity)}
}

func (f *gatedBatchingTestFSM) ApplyBatch(logs []*LogEntry) []any {
	responses := make([]any, len(logs))
	for i, log := range logs {
		responses[i] = f.Apply(log)
	}
	return responses
}

// waitForCondition проверяет условие cond с интервалом 2 мс.
// Если за время budget условие не выполнено, тест завершается
// с ошибкой и сообщением msg.
func waitForCondition(t *testing.T, budget time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		// poll-интервал condition-wait (не фиксированная пауза).
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for condition: %s", msg)
}
