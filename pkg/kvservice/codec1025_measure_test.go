package kvservice

import (
	"bytes"
	"crypto/sha256"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/raft/store"
)

// Точка входа измерений K-path. Параметры задаёт runner через окружение;
// без CODEC1025_CASE тест пропускается.
//
//	CODEC1025_CASE    — case_id строки (T1025-Kpath-..., COLL-...);
//	CODEC1025_VARIANT — base | cand;
//	CODEC1025_PAIR    — номер пары;
//	CODEC1025_MODE    — timing | full | fixture-only | lock | prepare;
//	CODEC1025_INPUT   — каталог закреплённых входов варианта;
//	CODEC1025_OUT     — путь raw JSON.
type kvMeasureEnv struct {
	CaseID, Variant, Pair, Mode, Input, Out string
}

type kvMeasureRaw struct {
	CaseID      string            `json:"case"`
	Variant     string            `json:"variant"`
	Pair        string            `json:"pair"`
	Mode        string            `json:"mode"`
	Operation   string            `json:"operation"`
	GoVersion   string            `json:"go"`
	GOMAXPROCS  int               `json:"gomaxprocs"`
	DurationNS  int64             `json:"duration_ns,omitempty"`
	LockHoldNS  int64             `json:"lock_hold_ns,omitempty"`
	TotalAlloc  uint64            `json:"delta_total_alloc"`
	HeapAlloc   int64             `json:"delta_heap_alloc"`
	Mallocs     uint64            `json:"delta_mallocs"`
	Frees       uint64            `json:"delta_frees"`
	NumGC       uint32            `json:"delta_num_gc"`
	H0          map[string]uint64 `json:"h0,omitempty"`
	H1          map[string]uint64 `json:"h1,omitempty"`
	GCOff       bool              `json:"gc_off"`
	Valid       bool              `json:"valid"`
	Invalid     string            `json:"invalid_reason,omitempty"`
	OutputBytes int               `json:"output_bytes"`
	OutputSHA   string            `json:"output_sha256,omitempty"`
	InputSHA    string            `json:"input_sha256,omitempty"`
	CorpusX     string            `json:"corpus_x"`
	Writes      int               `json:"sink_writes"`
}

func TestCodec1025Measure(t *testing.T) {
	env := kvMeasureEnv{
		CaseID: os.Getenv("CODEC1025_CASE"), Variant: os.Getenv("CODEC1025_VARIANT"), Pair: os.Getenv("CODEC1025_PAIR"),
		Mode: os.Getenv("CODEC1025_MODE"), Input: os.Getenv("CODEC1025_INPUT"), Out: os.Getenv("CODEC1025_OUT"),
	}
	if env.CaseID == "" {
		t.Skip("CODEC1025_CASE не задан: точка входа измерений вызывается только runner")
	}
	raw, err := runKVMeasure(t, &env)
	if err != nil {
		t.Fatalf("%s: %v", env.CaseID, err)
	}
	if env.Mode == "prepare" {
		return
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

// kvCase разбирает размер и операцию из case_id K-path.
func kvCase(caseID string) (pairs, keyLen, valueLen int, op string, err error) {
	i := strings.Index(caseID, "Kpath-")
	if i < 0 {
		return 0, 0, 0, "", fmt.Errorf("not a K-path case: %s", caseID)
	}
	rest := caseID[i+len("Kpath-"):]
	cut := strings.LastIndex(rest, "-")
	size, op := rest[:cut], rest[cut+1:]
	if size != "p0" {
		if _, err := fmt.Sscanf(size, "p%d-k%dv%d", &pairs, &keyLen, &valueLen); err != nil {
			return 0, 0, 0, "", err
		}
	}
	return pairs, keyLen, valueLen, op, nil
}

func runKVMeasure(t *testing.T, env *kvMeasureEnv) (*kvMeasureRaw, error) {
	pairs, keyLen, valueLen, op, err := kvCase(env.CaseID)
	if err != nil {
		return nil, err
	}
	if env.Variant != "base" && env.Variant != "cand" {
		return nil, fmt.Errorf("unknown variant %q", env.Variant)
	}
	raw := &kvMeasureRaw{CaseID: env.CaseID, Variant: env.Variant, Pair: env.Pair, Mode: env.Mode, Operation: op,
		GoVersion: runtime.Version(), GOMAXPROCS: runtime.GOMAXPROCS(0), CorpusX: kvCanon(kvPairs(pairs, keyLen, valueLen))}
	if env.Mode == "prepare" {
		return raw, prepareKVInputs(env.Input, env.Variant, pairs, keyLen, valueLen)
	}
	if env.Mode == "lock" {
		return raw, measureKVLock(raw, op, env, pairs, keyLen, valueLen)
	}
	switch op {
	case "Snapshot":
		return raw, measureKVSnapshot(raw, env, pairs, keyLen, valueLen)
	case "Persist":
		return raw, measureKVPersist(t, raw, env)
	case "Restore":
		return raw, measureKVRestore(raw, env, pairs, keyLen, valueLen)
	}
	return nil, fmt.Errorf("unknown operation %q", op)
}

// prepareKVInputs закрепляет входы варианта до серии: state.bin для
// Persist и опубликованный снимок для Restore, с SHA-256.
func prepareKVInputs(dir, variant string, pairs, keyLen, valueLen int) error {
	ds := NewDataStore()
	for k, v := range kvPairs(pairs, keyLen, valueLen) {
		ds.Put(k, v)
	}
	var data []byte
	var err error
	if variant == "base" {
		data, err = ds.Snapshot()
	} else {
		data, err = ds.snapshot1025()
	}
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "state.bin"), data, 0o600); err != nil {
		return err
	}
	snaps, err := store.NewFileSnapshot(filepath.Join(dir, "snap"), 1)
	if err != nil {
		return err
	}
	sink, err := snaps.Create(10, 2, 0, kvAnchorConfig())
	if err != nil {
		return err
	}
	if _, err := sink.Write(data); err != nil {
		return errors.Join(err, sink.Cancel())
	}
	if err := sink.Close(); err != nil {
		return err
	}
	sum := sha256.Sum256(data)
	manifest := fmt.Sprintf("%s  state.bin\n%s  snapshot-id\n", hex.EncodeToString(sum[:]), sink.ID())
	return os.WriteFile(filepath.Join(dir, "inputs.sha256"), []byte(manifest), 0o600)
}

// kvAnchorConfig — опора Q-V-n3-D32, как в параметрах строки Persist.
func kvAnchorConfig() raft.Configuration {
	cfg := raft.Configuration{}
	for i := 1; i <= 3; i++ {
		host := strings.Repeat("a", 20) + fmt.Sprintf("%06d", i)
		cfg.ConfigServers = append(cfg.ConfigServers, raft.ConfigServer{
			ID: raft.ServerID(i), Address: raft.ServerAddress(fmt.Sprintf("%s:%d", host, 10000+i)), Suffrage: raft.Voter,
		})
	}
	return cfg
}

// kvInputs читает закреплённые hashes и id снимка варианта.
func kvInputs(dir string) (stateSHA, snapshotID string, err error) {
	data, err := os.ReadFile(filepath.Join(dir, "inputs.sha256"))
	if err != nil {
		return "", "", err
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 2 {
		return "", "", errors.New("bad inputs.sha256")
	}
	stateSHA, _, _ = strings.Cut(lines[0], " ")
	snapshotID, _, _ = strings.Cut(lines[1], " ")
	return stateSHA, snapshotID, nil
}

// kvHeap — общая оснастка интервала H0…H1. heap=true — collector: GC до
// интервала, затем GC off и снятие предела памяти; иначе штатный GC.
type kvHeap struct {
	heap        bool
	oldPercent  int
	oldLimit    int64
	h0, h1      runtime.MemStats
	start, stop time.Time
}

func (h *kvHeap) begin() {
	if h.heap {
		runtime.GC()
		h.oldPercent = debug.SetGCPercent(-1)
		h.oldLimit = debug.SetMemoryLimit(math.MaxInt64)
	}
	runtime.ReadMemStats(&h.h0)
	h.start = time.Now()
}

func (h *kvHeap) end(raw *kvMeasureRaw) {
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

func kvBuildStore(pairs, keyLen, valueLen int) *DataStore {
	ds := NewDataStore()
	for k, v := range kvPairs(pairs, keyLen, valueLen) {
		ds.Put(k, v)
	}
	return ds
}

func kvSum(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func measureKVSnapshot(raw *kvMeasureRaw, env *kvMeasureEnv, pairs, keyLen, valueLen int) error {
	h := kvHeap{heap: env.Mode != "timing"}
	h.begin()
	kvs := &KVService{ds: kvBuildStore(pairs, keyLen, valueLen)}
	var snap raft.FSMSnapshot
	var err error
	if env.Mode != "fixture-only" {
		if env.Variant == "base" {
			snap, err = kvs.Snapshot()
		} else {
			var data []byte
			data, err = kvs.ds.snapshot1025()
			snap = &kvSnapshot{data: data}
		}
	}
	runtime.KeepAlive(kvs)
	runtime.KeepAlive(snap)
	h.end(raw)
	if err != nil {
		return err
	}
	if s, ok := snap.(*kvSnapshot); ok {
		raw.OutputBytes, raw.OutputSHA = len(s.data), kvSum(s.data)
	}
	return nil
}

// kvCountingSink считает вызовы Write одинаково для обоих вариантов.
type kvCountingSink struct {
	raft.SnapshotSink
	writes int
}

func (s *kvCountingSink) Write(p []byte) (int, error) {
	s.writes++
	return s.SnapshotSink.Write(p)
}

func measureKVPersist(t *testing.T, raw *kvMeasureRaw, env *kvMeasureEnv) error {
	wantSHA, _, err := kvInputs(env.Input)
	if err != nil {
		return err
	}
	f, err := os.Open(filepath.Join(env.Input, "state.bin"))
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	snaps, err := store.NewFileSnapshot(t.TempDir(), 1)
	if err != nil {
		return err
	}
	inner, err := snaps.Create(10, 2, 0, kvAnchorConfig())
	if err != nil {
		return err
	}
	sink := &kvCountingSink{SnapshotSink: inner}
	h := kvHeap{heap: env.Mode != "timing"}
	h.begin()
	data := make([]byte, info.Size())
	_, readErr := io.ReadFull(f, data)
	snap := &kvSnapshot{data: data}
	var persistErr error
	if env.Mode != "fixture-only" && readErr == nil {
		persistErr = snap.Persist(sink)
	}
	runtime.KeepAlive(snap)
	h.end(raw)
	if readErr != nil || persistErr != nil {
		return errors.Join(readErr, persistErr, inner.Cancel())
	}
	raw.InputSHA, raw.Writes = kvSum(data), sink.writes
	if raw.InputSHA != wantSHA {
		return errors.Join(fmt.Errorf("input hash %s, pinned %s", raw.InputSHA, wantSHA), inner.Cancel())
	}
	if env.Mode == "fixture-only" {
		return inner.Cancel()
	}
	if err := inner.Close(); err != nil {
		return err
	}
	raw.OutputBytes, raw.OutputSHA = len(data), raw.InputSHA
	return nil
}

func measureKVRestore(raw *kvMeasureRaw, env *kvMeasureEnv, pairs, keyLen, valueLen int) error {
	wantSHA, id, err := kvInputs(env.Input)
	if err != nil {
		return err
	}
	snaps, err := store.NewFileSnapshot(filepath.Join(env.Input, "snap"), 1)
	if err != nil {
		return err
	}
	_, reader, err := snaps.Open(id)
	if err != nil {
		return err
	}
	h := kvHeap{heap: env.Mode != "timing"}
	h.begin()
	kvs := &KVService{ds: kvBuildStore(pairs, keyLen, valueLen)}
	var restoreErr error
	if env.Mode != "fixture-only" {
		if env.Variant == "base" {
			restoreErr = kvs.Restore(reader)
		} else {
			restoreErr = kvs.restore1025(reader)
		}
	}
	runtime.KeepAlive(kvs)
	h.end(raw)
	if env.Mode == "fixture-only" {
		restoreErr = reader.Close()
	}
	if restoreErr != nil {
		return restoreErr
	}
	raw.InputSHA = wantSHA
	if env.Mode != "fixture-only" && kvCanon(kvs.ds.data) != raw.CorpusX {
		return errors.New("restored X differs from corpus")
	}
	return nil
}

// restore1025 — копия KVService.Restore с кандидатным DataStore.Restore.
func (kvs *KVService) restore1025(reader io.ReadCloser) error {
	defer func() { _ = reader.Close() }()
	data, err := io.ReadAll(reader)
	if err != nil {
		return err
	}
	return kvs.ds.restore1025(data)
}

// snapshotLockTimed — копии DataStore.Snapshot для таймера удержания ds.mu
// от успешного Lock до Unlock; base — прежний gob, cand — KVS1.
func (ds *DataStore) snapshotLockTimed(cand bool) ([]byte, time.Duration, error) {
	ds.mu.Lock()
	start := time.Now()
	var data []byte
	var err error
	if cand {
		data, err = kvs1Encode(ds.data)
	} else {
		var buf bytes.Buffer
		err = gob.NewEncoder(&buf).Encode(ds.data)
		data = buf.Bytes()
	}
	held := time.Since(start)
	ds.mu.Unlock()
	return data, held, err
}

func (ds *DataStore) restoreLockTimed(cand bool, data []byte) (time.Duration, error) {
	ds.mu.Lock()
	start := time.Now()
	ds.data = make(map[string]string)
	var err error
	if cand {
		var decoded map[string]string
		if decoded, err = kvs1Decode(data); err == nil {
			ds.data = decoded
		}
	} else {
		err = gob.NewDecoder(bytes.NewBuffer(data)).Decode(&ds.data)
	}
	held := time.Since(start)
	ds.mu.Unlock()
	return held, err
}

// measureKVLock — процесс lock hold; для Persist не запускается: Persist
// не берёт ds.mu.
func measureKVLock(raw *kvMeasureRaw, op string, env *kvMeasureEnv, pairs, keyLen, valueLen int) error {
	cand := env.Variant == "cand"
	ds := kvBuildStore(pairs, keyLen, valueLen)
	switch op {
	case "Snapshot":
		data, held, err := ds.snapshotLockTimed(cand)
		raw.LockHoldNS, raw.OutputBytes, raw.OutputSHA = held.Nanoseconds(), len(data), kvSum(data)
		raw.Valid = err == nil
		return err
	case "Restore":
		data, err := os.ReadFile(filepath.Join(env.Input, "state.bin"))
		if err != nil {
			return err
		}
		reader := io.NopCloser(bytes.NewReader(data))
		all, err := io.ReadAll(reader)
		if err != nil {
			return err
		}
		held, err := ds.restoreLockTimed(cand, all)
		raw.LockHoldNS, raw.InputSHA = held.Nanoseconds(), kvSum(data)
		raw.Valid = err == nil && kvCanon(ds.data) == raw.CorpusX
		return err
	}
	return fmt.Errorf("lock hold N/A for %s", op)
}

// TestCodec1025MeasureHarness — самопроверка оснастки на малом входе:
// копии с таймером дают bytes действующего кода, collector валиден.
func TestCodec1025MeasureHarness(t *testing.T) {
	ds := kvBuildStore(1000, 16, 16)
	prod, err := ds.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	// Порядок обхода map делает bytes gob недетерминированными даже у
	// действующего Snapshot; сравниваются длина и декодированный X.
	timed, _, err := ds.snapshotLockTimed(false)
	if err != nil || len(prod) != len(timed) {
		t.Fatalf("lock-timed base copy length differs from Snapshot: %v", err)
	}
	for _, data := range [][]byte{prod, timed} {
		back := NewDataStore()
		if err := back.Restore(data); err != nil || kvCanon(back.data) != kvCanon(ds.data) {
			t.Fatalf("base bytes decode to another X: %v", err)
		}
	}
	cand, _, err := ds.snapshotLockTimed(true)
	if err != nil {
		t.Fatal(err)
	}
	if want, _ := ds.snapshot1025(); !bytes.Equal(cand, want) {
		t.Fatal("lock-timed cand copy differs")
	}
	for _, variant := range []string{"base", "cand"} {
		dir := t.TempDir()
		if err := prepareKVInputs(dir, variant, 1000, 16, 16); err != nil {
			t.Fatal(err)
		}
		for _, op := range []string{"Snapshot", "Persist", "Restore"} {
			for _, mode := range []string{"timing", "full", "fixture-only", "lock"} {
				if mode == "lock" && op == "Persist" {
					continue
				}
				env := &kvMeasureEnv{CaseID: "T1025-Kpath-p1000-k16v16-" + op, Variant: variant, Mode: mode, Input: dir}
				raw, err := runKVMeasure(t, env)
				if err != nil || !raw.Valid {
					t.Fatalf("%s %s %s: %v %+v", variant, op, mode, err, raw)
				}
			}
		}
	}
}
