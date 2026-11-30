package store

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// measureEnv — параметры точки входа TestCodec1025Measure из окружения.
type measureEnv struct {
	CaseID, Variant, Pair, Mode, Out string
}

// measureRaw — структура raw JSON, которую ожидает runner (REV-027):
// метрики gates по именам из CORPUS_GATE_MAP.
type measureRaw struct {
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
	P50         float64           `json:"p50,omitempty"`
	P95         float64           `json:"p95,omitempty"`
	Throughput  float64           `json:"throughput,omitempty"`
	Connects    int               `json:"connects,omitempty"`
	Errors      int               `json:"errors,omitempty"`
	H0          map[string]uint64 `json:"h0,omitempty"`
	H1          map[string]uint64 `json:"h1,omitempty"`
}

// TestCodec1025Measure — точка входа измерений Wdur/Mpath/Spath/R в хранилище.
// Параметры задаёт runner через окружение; без CODEC1025_CASE тест пропускается.
func TestCodec1025Measure(t *testing.T) {
	env := measureEnv{
		CaseID: os.Getenv("CODEC1025_CASE"), Variant: os.Getenv("CODEC1025_VARIANT"),
		Pair: os.Getenv("CODEC1025_PAIR"), Mode: os.Getenv("CODEC1025_MODE"), Out: os.Getenv("CODEC1025_OUT"),
	}
	if env.CaseID == "" {
		t.Skip("CODEC1025_CASE не задан: точка входа измерений вызывается только runner")
	}
	raw, err := runMeasure(t, &env)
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

// measureHeap — общий интервал H0…H1 со штатным GC; collector для full-режима.
type measureHeap struct {
	heap        bool
	oldPercent  int
	oldLimit    int64
	h0, h1      runtime.MemStats
	start, stop time.Time
}

func (h *measureHeap) begin() {
	if h.heap {
		runtime.GC()
		h.oldPercent = debug.SetGCPercent(-1)
		h.oldLimit = debug.SetMemoryLimit(1<<63 - 1)
	}
	runtime.ReadMemStats(&h.h0)
	h.start = time.Now()
}

func (h *measureHeap) end(raw *measureRaw) {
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

// countingWriteSeam считает операции ввода-вывода writeSeam.
type countingWriteSeam struct {
	*writeSeam
	counts map[string]int
}

func newCountingWriteSeam(base writeSeam) *countingWriteSeam {
	c := &countingWriteSeam{writeSeam: &base, counts: map[string]int{}}
	// Исходные реализации фиксируются до переопределения: встраивание
	// *writeSeam делает присваивание c.createTmp изменением base, поэтому
	// замыкание, обращающееся к base.createTmp, стало бы рекурсивным.
	createTmp, writeHeader, writePayload := base.createTmp, base.writeHeader, base.writePayload
	syncFile, closeFile, rename := base.syncFile, base.closeFile, base.rename
	syncDir, openLog, writeLog := base.syncDir, base.openLog, base.writeLog
	c.createTmp = func(dir, name string) (writeAtFile, error) {
		c.counts["CreateTmp"]++
		return createTmp(dir, name)
	}
	c.writeHeader = func(f writeAtFile, h []byte) error {
		c.counts["Write"]++
		return writeHeader(f, h)
	}
	c.writePayload = func(f writeAtFile, p []byte) error {
		c.counts["Write"]++
		return writePayload(f, p)
	}
	c.syncFile = func(f writeAtFile) error {
		c.counts["Sync"]++
		return syncFile(f)
	}
	c.closeFile = func(f writeAtFile) error {
		c.counts["Close"]++
		return closeFile(f)
	}
	c.rename = func(dir, from, to string) error {
		c.counts["Rename"]++
		return rename(dir, from, to)
	}
	c.syncDir = func(dir string) error {
		c.counts["SyncDir"]++
		return syncDir(dir)
	}
	c.openLog = func(dir, name string) (writeAtFile, int64, error) {
		c.counts["OpenLog"]++
		return openLog(dir, name)
	}
	c.writeLog = func(f writeAtFile, b []byte, off int64) error {
		c.counts["Write"]++
		return writeLog(f, b, off)
	}
	return c
}

func (c *countingWriteSeam) snapshotCounts() map[string]int {
	out := make(map[string]int, len(c.counts))
	for k, v := range c.counts {
		out[k] = v
	}
	return out
}

// ioCounts сворачивает счётчики операций в скалярное значение exact-гейта
// I/O корпуса: сумма всех операций ввода-вывода за измеряемый интервал.
func ioCounts(counts map[string]int) int {
	total := 0
	for _, v := range counts {
		total += v
	}
	return total
}

// countingSnapshotOps считает операции ввода-вывода snapshotFileOps.
type countingSnapshotOps struct {
	ops    snapshotFileOps
	counts map[string]int
}

func newCountingSnapshotOps() *countingSnapshotOps {
	return &countingSnapshotOps{ops: defaultSnapshotFileOps(), counts: map[string]int{}}
}

func (c *countingSnapshotOps) seam() snapshotFileOps {
	ops, counts := c.ops, c.counts
	return snapshotFileOps{
		mkdir:     func(path string, mode fs.FileMode) error { counts["Mkdir"]++; return ops.mkdir(path, mode) },
		mkdirAll:  func(path string, mode fs.FileMode) error { counts["MkdirAll"]++; return ops.mkdirAll(path, mode) },
		create:    func(path string) (snapshotFile, error) { counts["Create"]++; return ops.create(path) },
		open:      func(path string) (snapshotFile, error) { counts["Open"]++; return ops.open(path) },
		write:     func(f snapshotFile, p []byte) (int, error) { counts["Write"]++; return ops.write(f, p) },
		syncFile:  func(f snapshotFile) error { counts["Sync"]++; return ops.syncFile(f) },
		closeFile: func(f snapshotFile) error { counts["Close"]++; return ops.closeFile(f) },
		stat:      func(path string) (fs.FileInfo, error) { counts["Stat"]++; return ops.stat(path) },
		readDir:   func(path string) ([]fs.DirEntry, error) { counts["ReadDir"]++; return ops.readDir(path) },
		rename:    func(a, b string) error { counts["Rename"]++; return ops.rename(a, b) },
		syncDir:   func(path string) error { counts["SyncDir"]++; return ops.syncDir(path) },
		remove:    func(path string) error { counts["Remove"]++; return ops.remove(path) },
		removeAll: func(path string) error { counts["RemoveAll"]++; return ops.removeAll(path) },
	}
}

// seam возвращает набор операций записи с подсчётом для newFileStorage,
// который принимает writeSeam по значению.
func (c *countingWriteSeam) seam() writeSeam {
	return writeSeam{
		createTmp:    c.createTmp,
		writeHeader:  c.writeHeader,
		writePayload: c.writePayload,
		syncFile:     c.syncFile,
		closeFile:    c.closeFile,
		rename:       c.rename,
		syncDir:      c.syncDir,
		openLog:      c.openLog,
		writeLog:     c.writeLog,
	}
}

// countingReadSeam считает операции чтения readSeam.
type countingReadSeam struct {
	*readSeam
	counts map[string]int
}

func newCountingReadSeam(base readSeam) *countingReadSeam {
	c := &countingReadSeam{readSeam: &base, counts: map[string]int{}}
	readDir, lstat, openRegular := base.readDir, base.lstat, base.openRegular
	readAll, readWhole, closeRead := base.readAll, base.readWhole, base.closeRead
	c.readDir = func(dir string) ([]entry, error) {
		c.counts["ReadDir"]++
		return readDir(dir)
	}
	c.lstat = func(dir, name string) (entryType, error) {
		c.counts["Lstat"]++
		return lstat(dir, name)
	}
	c.openRegular = func(dir, name string) (readFile, int64, error) {
		c.counts["Open"]++
		return openRegular(dir, name)
	}
	c.readAll = func(f readFile, n int) ([]byte, error) {
		c.counts["Read"]++
		return readAll(f, n)
	}
	c.readWhole = func(f readFile, size int64) ([]byte, error) {
		c.counts["Read"]++
		return readWhole(f, size)
	}
	c.closeRead = func(f readFile) error {
		c.counts["Close"]++
		return closeRead(f)
	}
	return c
}

// seam возвращает набор операций чтения с подсчётом для newFileStorage,
// который принимает readSeam по значению.
func (c *countingReadSeam) seam() readSeam {
	return readSeam{
		readDir:     c.readDir,
		lstat:       c.lstat,
		openRegular: c.openRegular,
		readAll:     c.readAll,
		readWhole:   c.readWhole,
		closeRead:   c.closeRead,
	}
}

// runMeasure выполняет измерение выбранной операции хранилища.
func runMeasure(t *testing.T, env *measureEnv) (*measureRaw, error) {
	if env.Variant != "base" && env.Variant != "cand" {
		return nil, fmt.Errorf("unknown variant %q", env.Variant)
	}
	raw := &measureRaw{
		CaseID: env.CaseID, Variant: env.Variant, Pair: env.Pair, Mode: env.Mode,
		Operation: env.CaseID, GoVersion: runtime.Version(), GOMAXPROCS: runtime.GOMAXPROCS(0),
		CorpusX: c1025CanonConfigStore(c1025Config(c1025QServers("N", 1000, "D240"))),
	}
	// REV-037: runner передаёт плановый case_id с префиксом T1025-;
	// диспетч работает по имени без префикса, raw хранит полный идентификатор.
	caseID := strings.TrimPrefix(env.CaseID, "T1025-")
	switch {
	case strings.HasPrefix(caseID, "Wdur-"):
		return measureWdur(t, env, raw)
	case strings.HasPrefix(caseID, "Mpath-"):
		return measureMpath(t, env, raw)
	case strings.HasPrefix(caseID, "Spath-"):
		return measureSpath(t, env, raw)
	case caseID == "R-S-only-Q1000-import":
		return measureSOnlyImport(t, env, raw)
	case strings.HasPrefix(caseID, "R-Q1000-import"):
		return measureImport(t, env, raw)
	case strings.HasPrefix(caseID, "R-Q1000-inspect"):
		return measureInspect(t, env, raw)
	case strings.HasPrefix(caseID, "R-Q1000-replacement"):
		return measureReplacement(t, env, raw)
	}
	return nil, fmt.Errorf("unknown store measure case %q", env.CaseID)
}

// fixtureState — стоп-состояние Wdur/Spath: снимок 10/2, терм 3, голос -1,
// суффикс записей 11..10+count.
func fixtureState(count int) contract.PersistentState {
	cfg := c1025Config(c1025QServers("N", 1000, "D240"))
	return contract.PersistentState{
		CurrentTerm: 3, VotedFor: -1, LastSnapshotIndex: 10, LastSnapshotTerm: 2,
		SnapshotID: "2-10-1", SnapshotConfigIndex: 0, SnapshotConfiguration: cfg,
	}
}

func fixtureEntries(count int) []contract.LogEntry {
	entries := make([]contract.LogEntry, 0, count)
	payload := bytes.Repeat([]byte{'v'}, 128)
	for i := 0; i < count; i++ {
		entries = append(entries, contract.LogEntry{Index: 11 + i, Term: 2, Type: contract.LogCommand, Data: payload})
	}
	return entries
}

// measureWdur измеряет долговечную запись одного пакета состояния в WAL.
// Входы: пустое атомарное хранилище; измеряемый путь — StoreState,
// пишущий первый базовый пакет состояния (State shape) с синхронизацией.
func measureWdur(t *testing.T, env *measureEnv, raw *measureRaw) (*measureRaw, error) {
	dir := t.TempDir()
	ws := newCountingWriteSeam(defaultWriteSeam())
	fs := newFileStorage(dir, ws.seam(), defaultReadSeam())
	state := fixtureState(1)
	entries := fixtureEntries(1)
	if err := fs.loadAll(); err != nil {
		return nil, err
	}
	before := ws.snapshotCounts()
	h := &measureHeap{heap: env.Mode != "timing"}
	h.begin()
	var written int
	if env.Variant == "cand" {
		// REV-040: cand — тестовая копия base-ветки StoreState (writeAtomicLocked)
		// с единственным отличием: пакет строится candEncodePacket (CFC1-R).
		n, err := candStoreBase(dir, ws.seam(), state, encodedFromContract(entries))
		if err != nil {
			return nil, err
		}
		written = n
	} else {
		result := fs.StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog, Entries: entries})
		if result.Writes == 0 {
			return nil, fmt.Errorf("StoreState did not write a packet")
		}
		written = int(result.BytesWritten)
	}
	h.end(raw)
	raw.Bytes = written
	raw.BOP = float64(raw.TotalAlloc) / 1
	raw.AllocsOp = float64(raw.Mallocs) / 1
	counts := map[string]int{}
	for k, v := range ws.snapshotCounts() {
		counts[k] = v - before[k]
	}
	raw.IO, raw.IOOps = ioCounts(counts), counts
	if env.Variant == "cand" {
		got, candEntries, err := candLoadState(dir)
		if err != nil {
			return nil, err
		}
		if !reflectDeepEqualState(got, state) || len(candEntries) != len(entries) {
			return nil, fmt.Errorf("cand LoadState mismatch")
		}
		return raw, nil
	}
	got, entries2, err := fs.LoadState()
	if err != nil {
		return nil, err
	}
	if !reflectDeepEqualState(got, state) || len(entries2) != len(entries) {
		return nil, fmt.Errorf("LoadState mismatch after StoreState")
	}
	return raw, nil
}

func reflectDeepEqualState(a, b contract.PersistentState) bool {
	return a.CurrentTerm == b.CurrentTerm && a.VotedFor == b.VotedFor &&
		a.LastSnapshotIndex == b.LastSnapshotIndex && a.LastSnapshotTerm == b.LastSnapshotTerm &&
		a.SnapshotID == b.SnapshotID && a.SnapshotConfigIndex == b.SnapshotConfigIndex
}

// measureMpath измеряет публикацию метаданных снимка: два объекта body 64KiB,
// retain 1, Reap оставляет активный ID и удаляет другой. Измеряемый путь —
// Create/Write/Close и Reap через FileSnapshot. fixture-only создаёт оба
// снимка без Reap: контроль оснастки с двумя активными снимками.
func measureMpath(t *testing.T, env *measureEnv, raw *measureRaw) (*measureRaw, error) {
	dir := t.TempDir()
	counting := newCountingSnapshotOps()
	snaps, err := newFileSnapshot(dir, 1, counting.seam())
	if err != nil {
		return nil, err
	}
	if err := snaps.EnableManagedRetention(); err != nil {
		return nil, err
	}
	cfg := c1025Config(c1025QServers("N", 1000, "D240"))
	body := bytes.Repeat([]byte{'s'}, 64<<10)
	var ids []string
	h := &measureHeap{heap: env.Mode != "timing"}
	h.begin()
	if env.Variant == "cand" {
		// REV-040: cand — тестовая копия publish (createLocked+Close) с
		// единственным отличием: meta.dat пишется SMD1 (candPublishSnapshot).
		for i := 0; i < 2; i++ {
			id, err := candPublishSnapshot(dir, defaultSnapshotFileOps(), 10, 2, cfg, body)
			if err != nil {
				return nil, err
			}
			ids = append(ids, id)
		}
		if env.Mode != "fixture-only" {
			if err := candReapKeep(dir, ids[1]); err != nil {
				return nil, err
			}
		}
	} else {
		for i := 0; i < 2; i++ {
			sink, err := snaps.Create(10, 2, 0, cfg)
			if err != nil {
				return nil, err
			}
			if _, err := sink.Write(body); err != nil {
				return nil, err
			}
			if err := sink.Close(); err != nil {
				return nil, err
			}
			ids = append(ids, sink.ID())
		}
		if env.Mode != "fixture-only" {
			if err := snaps.ReapSnapshots(ids[1]); err != nil {
				return nil, err
			}
		}
	}
	h.end(raw)
	raw.Bytes = len(body) * 2
	raw.BOP = float64(raw.TotalAlloc) / 1
	raw.AllocsOp = float64(raw.Mallocs) / 1
	raw.IO, raw.IOOps = ioCounts(counting.counts), counting.counts
	if env.Variant == "cand" {
		// Проверка SMD1-набора без production List: каталоги snapshots/.
		entries, err := defaultSnapshotFileOps().readDir(filepath.Join(dir, _snapshotsSubdir))
		if err != nil {
			return nil, err
		}
		names := map[string]bool{}
		for _, e := range entries {
			if e.IsDir() {
				names[e.Name()] = true
			}
		}
		want := 2
		if env.Mode != "fixture-only" {
			want = 1
		}
		if len(names) != want || !names[ids[1]] {
			return nil, fmt.Errorf("cand reap kept %v, want %d with %s", names, want, ids[1])
		}
		return raw, nil
	}
	active, err := snaps.List()
	if err != nil {
		return nil, err
	}
	if env.Mode == "fixture-only" {
		if len(active) != 2 {
			return nil, fmt.Errorf("fixture kept %v, want 2 snapshots", active)
		}
	} else if len(active) != 1 || active[0].ID != ids[1] {
		return nil, fmt.Errorf("reap kept %v, want [%s]", active, ids[1])
	}
	return raw, nil
}

// measureSpath измеряет FileL Set/Get последовательности скалярных полей:
// term 64→65, vote -1→64, snapshotIndex 63→64, snapshotTerm 63→64, суффикс
// 65..80 term 64; затем Get выбранного поля. Измеряемый путь — Set/Get
// FileStorage с записью и переименованием файлов.
func measureSpath(t *testing.T, env *measureEnv, raw *measureRaw) (*measureRaw, error) {
	dir := t.TempDir()
	ws := newCountingWriteSeam(defaultWriteSeam())
	rs := newCountingReadSeam(defaultReadSeam())
	fs := newFileStorage(dir, ws.seam(), rs.seam())
	if err := fs.loadAll(); err != nil {
		return nil, err
	}
	order := []struct {
		key   string
		value int
	}{
		{stateTermKey, 64}, {stateVoteKey, -1}, {stateSnapshotIndexKey, 63},
		{stateSnapshotTermKey, 63}, {stateTermKey, 65}, {stateVoteKey, 64},
		{stateSnapshotIndexKey, 64}, {stateSnapshotTermKey, 64},
	}
	// REV-040: Set прежним порядком, затем Get выбранного поля — обе
	// операции внутри измеряемого интервала (корпус Spath-FileL).
	beforeW := ws.snapshotCounts()
	beforeR := rs.counts
	scalarOf := stateScalar
	if env.Variant == "cand" {
		// cand: скаляр кодируется GSI1 вместо gob-int.
		scalarOf = func(st contract.PersistentState, key string) ([]byte, error) {
			return gsi1Encode(scalarFieldValue(st, key)), nil
		}
	}
	h := &measureHeap{heap: env.Mode != "timing"}
	h.begin()
	for _, op := range order {
		st := contract.PersistentState{CurrentTerm: op.value, VotedFor: op.value, LastSnapshotIndex: op.value, LastSnapshotTerm: op.value}
		scalar, err := scalarOf(st, op.key)
		if err != nil {
			return nil, err
		}
		fs.Set(op.key, scalar)
	}
	got, ok := fs.Get(order[len(order)-1].key)
	h.end(raw)
	if !ok {
		return nil, fmt.Errorf("Get %s failed", order[len(order)-1].key)
	}
	last := order[len(order)-1].value
	var want []byte
	if env.Variant == "cand" {
		want = gsi1Encode(last)
	} else {
		w, err := stateScalar(contract.PersistentState{CurrentTerm: last, VotedFor: last, LastSnapshotIndex: last, LastSnapshotTerm: last}, order[len(order)-1].key)
		if err != nil {
			return nil, err
		}
		want = w
	}
	if !bytes.Equal(got, want) {
		return nil, fmt.Errorf("Get %s = %x, want %x", order[len(order)-1].key, got, want)
	}
	raw.Bytes = len(got)
	raw.BOP = float64(raw.TotalAlloc) / 1
	raw.AllocsOp = float64(raw.Mallocs) / 1
	counts := map[string]int{}
	for k, v := range ws.snapshotCounts() {
		counts[k] = v - beforeW[k]
	}
	for k, v := range rs.counts {
		counts[k] += v - beforeR[k]
	}
	raw.IO, raw.IOOps = ioCounts(counts), counts
	return raw, nil
}

// measureImport измеряет транзакцию импорта migration §8: полная замена
// журнала через UpgradeFileStorageV3 без вычитания. Измеряемый путь — вся
// транзакция импорта.
func measureImport(t *testing.T, env *measureEnv, raw *measureRaw) (*measureRaw, error) {
	dir := t.TempDir()
	cfg := c1025Config(c1025QServers("N", 1000, "D240"))
	body := bytes.Repeat([]byte{'s'}, 64<<10)
	snaps, err := NewFileSnapshot(dir, 1)
	if err != nil {
		return nil, err
	}
	sink, err := snaps.Create(10, 2, 0, cfg)
	if err != nil {
		return nil, err
	}
	if _, err := sink.Write(body); err != nil {
		return nil, err
	}
	if err := sink.Close(); err != nil {
		return nil, err
	}
	legacy := NewFileStorage(dir)
	legacy.RewriteLog(fixtureEntries(1024))
	for key, st := range map[string]contract.PersistentState{
		stateTermKey:          {CurrentTerm: 3},
		stateVoteKey:          {VotedFor: -1},
		stateSnapshotIndexKey: {LastSnapshotIndex: 10},
		stateSnapshotTermKey:  {LastSnapshotTerm: 2},
	} {
		scalar, err := stateScalar(st, key)
		if err != nil {
			return nil, err
		}
		legacy.Set(key, scalar)
	}
	ws := newCountingWriteSeam(defaultWriteSeam())
	h := &measureHeap{heap: env.Mode != "timing"}
	h.begin()
	var errImport error
	if env.Mode != "fixture-only" {
		if env.Variant == "cand" {
			// REV-040: cand — копия upgradeStorage с единственным отличием:
			// финальный base-пакет пишется CFC1-R (candStoreBase); шаги
			// loadAll/readUpgradeSource/anchor/backup — production (кодек v3
			// нейтрален: копии файлов и чтение источника).
			errImport = candUpgradeV3(dir, snaps, ws.seam())
		} else {
			errImport = upgradeFileStorageV3(dir, snaps, ws.seam())
		}
	}
	h.end(raw)
	if errImport != nil {
		return nil, errImport
	}
	info, err := os.Stat(filepath.Join(dir, _logFileName))
	if err != nil {
		return nil, err
	}
	raw.Bytes = int(info.Size())
	raw.BOP = float64(raw.TotalAlloc) / 1
	raw.AllocsOp = float64(raw.Mallocs) / 1
	raw.IO, raw.IOOps = ioCounts(ws.counts), ws.counts
	return raw, nil
}

// measureInspect измеряет строгий осмотр набора v4 через InspectRecoverySource.
// Измеряемый путь — все readers набора; транзакция импорта не входит.
func measureInspect(t *testing.T, env *measureEnv, raw *measureRaw) (*measureRaw, error) {
	dir := t.TempDir()
	cfg := c1025Config(c1025QServers("N", 1000, "D240"))
	body := bytes.Repeat([]byte{'s'}, 64<<10)
	snaps, err := NewFileSnapshot(dir, 1)
	if err != nil {
		return nil, err
	}
	sink, err := snaps.Create(10, 2, 0, cfg)
	if err != nil {
		return nil, err
	}
	if _, err := sink.Write(body); err != nil {
		return nil, err
	}
	if err := sink.Close(); err != nil {
		return nil, err
	}
	state := contract.PersistentState{CurrentTerm: 3, VotedFor: -1, LastSnapshotIndex: 10, LastSnapshotTerm: 2,
		SnapshotID: sink.ID(), SnapshotConfigIndex: 0, SnapshotConfiguration: cfg}
	if env.Variant == "cand" {
		// REV-040: cand-набор — снимок SMD1, v4-журнал CFC1-R, конфигурации
		// Data — CFC1; production-снимок отсутствует: набор строят только
		// кандидатные писатели; осмотр выполняет candInspectSource (копия Inspect).
		if err := os.RemoveAll(dir); err != nil {
			return nil, err
		}
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
		cfgCFC1 := mustCFC1(t, cfg)
		if _, err := candPublishSnapshot(dir, defaultSnapshotFileOps(), 10, 2, cfg, body); err != nil {
			return nil, err
		}
		id := candSnapshotID(t, dir)
		insp := []contract.LogEntry{{Index: 11, Term: 2, Type: contract.LogConfiguration, Data: cfgCFC1}}
		cmd := c1025Cmd128KVC1(t)
		for i := 12; i <= 1034; i++ {
			insp = append(insp, contract.LogEntry{Index: i, Term: 2, Type: contract.LogCommand, Data: cmd})
		}
		st := contract.PersistentState{CurrentTerm: 3, VotedFor: -1, LastSnapshotIndex: 10, LastSnapshotTerm: 2,
			SnapshotID: id, SnapshotConfigIndex: 0, SnapshotConfiguration: cfg}
		if _, err := candStoreBase(dir, defaultWriteSeam(), st, encodedFromContract(insp)); err != nil {
			return nil, err
		}
		_ = state
	} else {
		NewFileStorage(dir).StoreState(contract.StateWrite{State: state, Mode: contract.ReplaceLog, Entries: fixtureEntries(1024)})
	}
	h := &measureHeap{heap: env.Mode != "timing"}
	h.begin()
	var set contract.RecoverySet
	if env.Mode != "fixture-only" {
		if env.Variant == "cand" {
			set, err = candInspectSource(dir)
		} else {
			set, err = InspectRecoverySource(dir)
		}
	}
	h.end(raw)
	if err != nil {
		return nil, err
	}
	if env.Mode != "fixture-only" && (set.State.CurrentTerm != 3 || len(set.Entries) != 1024) {
		return nil, fmt.Errorf("inspect returned wrong set")
	}
	raw.Bytes = 1024 * 128
	raw.BOP = float64(raw.TotalAlloc) / 1
	raw.AllocsOp = float64(raw.Mallocs) / 1
	return raw, nil
}

// measureReplacement измеряет полную цепочку замены P→A→Rs через
// prepareReplacementUsing и checkReplacementStartupUsing. Измеряемый путь —
// вся цепочка от входа в P до возврата Rs.
func measureReplacement(t *testing.T, env *measureEnv, raw *measureRaw) (*measureRaw, error) {
	f := newReplacementFixture1025(t, t.TempDir(), "Q1000")
	if env.Variant == "cand" {
		// REV-040: cand-цепочка читает SMD1/CFC1-данные через хуки реплики.
		restore := candReplacementFixture(t, f)
		defer restore()
	}
	tr := &replacementTrace1025{counts: map[string]int{}}
	ops := tracedReplacementOps(tr)
	h := &measureHeap{heap: env.Mode != "timing"}
	h.begin()
	var errChain error
	if env.Mode != "fixture-only" {
		errChain = runReplacementChain1025(t, f, ops)
	}
	h.end(raw)
	if errChain != nil {
		return nil, errChain
	}
	logPath := filepath.Join(f.dest, _logFileName)
	if env.Mode == "fixture-only" {
		logPath = filepath.Join(f.source, _logFileName)
	}
	info, err := os.Stat(logPath)
	if err != nil {
		return nil, err
	}
	raw.Bytes = int(info.Size())
	raw.BOP = float64(raw.TotalAlloc) / 1
	raw.AllocsOp = float64(raw.Mallocs) / 1
	raw.IO, raw.IOOps = ioCounts(tr.counts), tr.counts
	return raw, nil
}

// TestCodec1025MeasureHarness — самопроверка оснастки на малом входе.
func TestCodec1025MeasureHarness(t *testing.T) {
	for _, env := range []*measureEnv{
		{CaseID: "Wdur-Q1000-State", Variant: "base", Pair: "0", Mode: "timing"},
		{CaseID: "Wdur-Q1000-State", Variant: "cand", Pair: "1", Mode: "timing"},
		{CaseID: "Mpath-Q1000-o2-Publish", Variant: "base", Pair: "0", Mode: "timing"},
		{CaseID: "Mpath-Q1000-o2-Publish", Variant: "cand", Pair: "1", Mode: "timing"},
		{CaseID: "Spath-FileL-term", Variant: "base", Pair: "0", Mode: "timing"},
		{CaseID: "Spath-FileL-term", Variant: "cand", Pair: "1", Mode: "timing"},
		{CaseID: "R-Q1000-import", Variant: "base", Pair: "0", Mode: "timing"},
		{CaseID: "R-Q1000-import", Variant: "cand", Pair: "1", Mode: "timing"},
		{CaseID: "R-Q1000-inspect", Variant: "base", Pair: "0", Mode: "timing"},
		{CaseID: "R-Q1000-inspect", Variant: "cand", Pair: "1", Mode: "timing"},
		{CaseID: "R-Q1000-replacement", Variant: "base", Pair: "0", Mode: "timing"},
		{CaseID: "R-Q1000-replacement", Variant: "cand", Pair: "1", Mode: "timing"},
	} {
		raw, err := runMeasure(t, env)
		if err != nil || !raw.Valid {
			t.Fatalf("%s %s: %v %+v", env.CaseID, env.Variant, err, raw)
		}
		if raw.DurationNS <= 0 || raw.BOP < 0 || raw.AllocsOp < 0 || raw.Bytes <= 0 {
			t.Fatalf("%s: missing metrics: %+v", env.CaseID, raw)
		}
	}
}
