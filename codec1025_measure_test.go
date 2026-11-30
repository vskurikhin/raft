package raft

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

// c1025MeasureEnv — параметры точки входа TestCodec1025Measure из окружения.
type c1025MeasureEnv struct {
	CaseID, Variant, Pair, Mode, Out string
}

// c1025MeasureRaw — структура raw JSON, которую ожидает runner (REV-027):
// метрики gates по именам из CORPUS_GATE_MAP.
type c1025MeasureRaw struct {
	CaseID      string            `json:"case"`
	Variant     string            `json:"variant"`
	Pair        string            `json:"pair"`
	Mode        string            `json:"mode"`
	Operation   string            `json:"operation"`
	GoVersion   string            `json:"go"`
	GOMAXPROCS  int               `json:"gomaxprocs"`
	DurationNS  int64             `json:"duration_ns,omitempty"`
	TotalAlloc  uint64            `json:"delta_total_alloc"`
	HeapAlloc   int64             `json:"delta_heap_alloc"`
	Mallocs     uint64            `json:"delta_mallocs"`
	Frees       uint64            `json:"delta_frees"`
	NumGC       uint32            `json:"delta_num_gc"`
	GCOff       bool              `json:"gc_off"`
	Valid       bool              `json:"valid"`
	Invalid     string            `json:"invalid_reason,omitempty"`
	OutputBytes int               `json:"output_bytes"`
	OutputSHA   string            `json:"output_sha256,omitempty"`
	InputSHA    string            `json:"input_sha256,omitempty"`
	CorpusX     string            `json:"corpus_x"`
	SinkWrites  int               `json:"sink_writes"`
	BOP         float64           `json:"B/op,omitempty"`
	AllocsOp    float64           `json:"allocs/op,omitempty"`
	Bytes       int               `json:"bytes,omitempty"`
	IO          int               `json:"io"`
	IOOps       map[string]int    `json:"io_ops,omitempty"`
	H0          map[string]uint64 `json:"h0,omitempty"`
	H1          map[string]uint64 `json:"h1,omitempty"`
}

// TestCodec1025Measure — точка входа измерений Cpath/Spath в корневом пакете.
// Параметры задаёт runner через окружение; без CODEC1025_CASE тест пропускается.
func TestCodec1025Measure(t *testing.T) {
	env := c1025MeasureEnv{
		CaseID: os.Getenv("CODEC1025_CASE"), Variant: os.Getenv("CODEC1025_VARIANT"),
		Pair: os.Getenv("CODEC1025_PAIR"), Mode: os.Getenv("CODEC1025_MODE"), Out: os.Getenv("CODEC1025_OUT"),
	}
	if env.CaseID == "" {
		t.Skip("CODEC1025_CASE не задан: точка входа измерений вызывается только runner")
	}
	raw, err := runC1025Measure(t, &env)
	if err != nil {
		t.Fatalf("%s: %v", env.CaseID, err)
	}
	data, err := json.MarshalIndent(raw, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(env.Out, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if !raw.Valid {
		t.Fatalf("invalid observation: %s", raw.Invalid)
	}
}

// c1025MeasureHeap — общий интервал H0…H1 со штатным GC; collector для full-режима.
type c1025MeasureHeap struct {
	heap        bool
	oldPercent  int
	oldLimit    int64
	h0, h1      runtime.MemStats
	start, stop time.Time
}

func (h *c1025MeasureHeap) begin() {
	if h.heap {
		runtime.GC()
		h.oldPercent = debug.SetGCPercent(-1)
		h.oldLimit = debug.SetMemoryLimit(1<<63 - 1)
	}
	runtime.ReadMemStats(&h.h0)
	h.start = time.Now()
}

func (h *c1025MeasureHeap) end(raw *c1025MeasureRaw) {
	h.stop = time.Now()
	runtime.ReadMemStats(&h.h1)
	if h.heap {
		debug.SetGCPercent(h.oldPercent)
		debug.SetMemoryLimit(h.oldLimit)
	}
	raw.DurationNS = h.stop.Sub(h.start).Nanoseconds()
	raw.TotalAlloc = h.h1.TotalAlloc - h.h0.TotalAlloc
	raw.HeapAlloc = int64(h.h1.HeapAlloc) - int64(h.h0.HeapAlloc)
	raw.Mallocs = h.h1.Mallocs - h.h0.Mallocs
	raw.Frees = h.h1.Frees - h.h0.Frees
	raw.NumGC = h.h1.NumGC - h.h0.NumGC
	raw.GCOff = h.heap
	raw.H0 = map[string]uint64{"TotalAlloc": h.h0.TotalAlloc, "HeapAlloc": h.h0.HeapAlloc, "Mallocs": h.h0.Mallocs, "Frees": h.h0.Frees, "NumGC": uint64(h.h0.NumGC)}
	raw.H1 = map[string]uint64{"TotalAlloc": h.h1.TotalAlloc, "HeapAlloc": h.h1.HeapAlloc, "Mallocs": h.h1.Mallocs, "Frees": h.h1.Frees, "NumGC": uint64(h.h1.NumGC)}
	raw.Valid = true
	if h.heap {
		switch {
		case raw.NumGC != 0:
			raw.Valid, raw.Invalid = false, "GC inside interval"
		case raw.HeapAlloc != int64(raw.TotalAlloc):
			raw.Valid, raw.Invalid = false, "delta HeapAlloc differs from delta TotalAlloc"
		}
	}
}

// c1025MeasureStateKeys — ключи скалярных полей FileStorage для Spath.
var c1025MeasureStateKeys = []string{"currentTerm", "votedFor", "lastSnapshotIndex", "lastSnapshotTerm"}

// c1025MeasureScalar кодирует int как gob — прежний скалярный формат хранилища.
func c1025MeasureScalar(v int) ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// runC1025Measure выполняет измерение выбранной операции корневого пакета.
func runC1025Measure(t *testing.T, env *c1025MeasureEnv) (*c1025MeasureRaw, error) {
	if env.Variant != "base" && env.Variant != "cand" {
		return nil, fmt.Errorf("unknown variant %q", env.Variant)
	}
	raw := &c1025MeasureRaw{
		CaseID: env.CaseID, Variant: env.Variant, Pair: env.Pair, Mode: env.Mode,
		Operation: env.CaseID, GoVersion: runtime.Version(), GOMAXPROCS: runtime.GOMAXPROCS(0),
		CorpusX: c1025CanonConfig(c1025Anchor("Q1000")),
	}
	// REV-037: runner передаёт плановый case_id с префиксом T1025-;
	// диспетч работает по имени без префикса, raw хранит полный идентификатор.
	caseID := strings.TrimPrefix(env.CaseID, "T1025-")
	switch {
	case strings.HasPrefix(caseID, "Cpath-") && strings.HasSuffix(caseID, "-CreatePersist"):
		return measureC1025CreatePersist(t, env, raw)
	case strings.HasPrefix(caseID, "Spath-"):
		return measureC1025Spath(t, env, raw)
	}
	return nil, fmt.Errorf("unknown root measure case %q", env.CaseID)
}

// measureC1025CreatePersist измеряет create+persist LogConfiguration entry:
// encode конфигурации (base gob / cand cfc1), создание записи LogConfiguration
// и сохранение через StoreState. Измеряемый путь — от encode до возврата
// StoreState; persist выполняется в MapStorage (без дискового ввода-вывода).
func measureC1025CreatePersist(t *testing.T, env *c1025MeasureEnv, raw *c1025MeasureRaw) (*c1025MeasureRaw, error) {
	cfg := c1025Anchor("Q1000")
	state := contract.PersistentState{
		CurrentTerm: 3, VotedFor: -1, LastSnapshotIndex: 10, LastSnapshotTerm: 2,
		SnapshotID: "2-10-1", SnapshotConfigIndex: 0, SnapshotConfiguration: cfg,
	}
	ms := store.NewMapStorage()
	// REV-040: кодирование конфигурации входит в измеряемый интервал —
	// путь строки «create+persist entry» начинается с create (encode).
	h := &c1025MeasureHeap{heap: env.Mode != "timing"}
	var data []byte
	h.begin()
	var err error
	if env.Variant == "base" {
		data, err = EncodeConfiguration(cfg)
	} else {
		data, err = cfc1Encode(cfg)
	}
	if err != nil {
		return nil, err
	}
	entry := LogEntry{Index: 11, Term: 2, Type: LogConfiguration, Data: data}
	if env.Mode != "fixture-only" {
		ms.StoreState(contract.StateWrite{Mode: contract.ReplaceLog, State: state, Entries: []LogEntry{entry}})
	}
	h.end(raw)
	raw.Bytes = len(data)
	raw.BOP = float64(raw.TotalAlloc) / 1
	raw.AllocsOp = float64(raw.Mallocs) / 1
	return raw, nil
}

// measureC1025Spath измеряет FileL Set/Get последовательности скалярных полей
// (те же значения, что у store-строки Spath-FileL-term): Set в прежнем порядке,
// затем Get выбранного поля. Измеряемый путь — Set/Get FileStorage с записью и
// переименованием файлов; I/O — число завершённых записей на диск.
func measureC1025Spath(t *testing.T, env *c1025MeasureEnv, raw *c1025MeasureRaw) (*c1025MeasureRaw, error) {
	dir := t.TempDir()
	fs := store.NewFileStorage(dir)
	order := []struct {
		key   string
		value int
	}{
		{"currentTerm", 64}, {"votedFor", -1}, {"lastSnapshotIndex", 63},
		{"lastSnapshotTerm", 63}, {"currentTerm", 65}, {"votedFor", 64},
		{"lastSnapshotIndex", 64}, {"lastSnapshotTerm", 64},
	}
	// REV-040: Set прежним порядком и Get — обе операции внутри интервала;
	// cand кодирует скаляр GSI1 вместо gob-int.
	scalarOf := func(v int) ([]byte, error) {
		if env.Variant == "cand" {
			return gsi1Encode(v), nil
		}
		return c1025MeasureScalar(v)
	}
	before := fs.WriteCount()
	h := &c1025MeasureHeap{heap: env.Mode != "timing"}
	h.begin()
	var got []byte
	var ok bool
	if env.Mode != "fixture-only" {
		for _, op := range order {
			scalar, err := scalarOf(op.value)
			if err != nil {
				return nil, err
			}
			fs.Set(op.key, scalar)
		}
		got, ok = fs.Get(order[len(order)-1].key)
	}
	h.end(raw)
	if !ok {
		return nil, fmt.Errorf("Get %s failed", order[len(order)-1].key)
	}
	want, err := scalarOf(order[len(order)-1].value)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(got, want) {
		return nil, fmt.Errorf("Get %s = %x, want %x", order[len(order)-1].key, got, want)
	}
	raw.Bytes = len(got)
	raw.BOP = float64(raw.TotalAlloc) / 1
	raw.AllocsOp = float64(raw.Mallocs) / 1
	raw.IO = fs.WriteCount() - before
	return raw, nil
}

// TestCodec1025MeasureHarness — самопроверка оснастки на малом входе.
func TestCodec1025MeasureHarness(t *testing.T) {
	for _, env := range []*c1025MeasureEnv{
		{CaseID: "Cpath-Q1000-CreatePersist", Variant: "base", Pair: "0", Mode: "timing"},
		{CaseID: "Cpath-Q1000-CreatePersist", Variant: "cand", Pair: "1", Mode: "timing"},
		{CaseID: "Spath-FileL-term", Variant: "base", Pair: "0", Mode: "timing"},
		{CaseID: "Spath-FileL-term", Variant: "cand", Pair: "1", Mode: "timing"},
	} {
		raw, err := runC1025Measure(t, env)
		if err != nil || !raw.Valid {
			t.Fatalf("%s %s: %v %+v", env.CaseID, env.Variant, err, raw)
		}
		if raw.DurationNS <= 0 || raw.BOP < 0 || raw.AllocsOp < 0 || raw.Bytes <= 0 {
			t.Fatalf("%s: missing metrics: %+v", env.CaseID, raw)
		}
	}
}
