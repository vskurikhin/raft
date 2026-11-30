package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/raft/codec"
	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// configReplacementFlags и configValues — локальные структуры с полями
// флагов узла, которые читает копия цепочки замены.
type configReplacementFlags struct {
	Prepare     string
	Manifest    string
	Source      string
	Destination string
	Inventory   string
	ID          int
}

type configValues struct {
	Replacement      configReplacementFlags
	RPCAddress       net.Addr
	Number           int
	DataDir          string
	MaintenanceStdin bool
	PprofAddress     string
}

// c1025BinaryEnv — путь к собранной из HEAD программе узла для E2/E3.
const c1025BinaryEnv = "CODEC1025_RAFTKV_BIN"

// replacementFixture1025 — входы строки replacement на одном TempDir.
type replacementFixture1025 struct {
	n                 int
	root, source      string
	dest, parent      string
	manifest, invPath string
	inventory         replacementInventory
	xRepl             contract.Configuration
}

var c1025Anchors = map[string]struct {
	comp string
	n    int
	cls  string
}{
	"Q3": {"V", 3, "D32"}, "Q25": {"N", 25, "D96"}, "Q1000": {"N", 1000, "D240"},
}

// c1025Cmd128KVC1 — KVC1 Put ID=1 key='k' value='v'×87, 128 bytes.
func c1025Cmd128KVC1(t *testing.T) []byte {
	t.Helper()
	data, err := codec.EncodeCommand(codec.Command{Kind: codec.KindPut, ID: 1, Key: "k", Value: strings.Repeat("v", 87)})
	if err != nil || len(data) != 128 {
		t.Fatalf("Cmd128: %d bytes, %v", len(data), err)
	}
	return data
}

// newReplacementFixture1025 строит стоп-набор, X_repl и evidence по
// описанию строки: снимок 10/2 с опорой, запись 11 — X_repl, 12..1034 —
// Cmd128, терм 3, голос -1.
func newReplacementFixture1025(t *testing.T, root, anchor string) *replacementFixture1025 {
	t.Helper()
	a := c1025Anchors[anchor]
	base := c1025Config(c1025QServers(a.comp, a.n, a.cls))
	f := &replacementFixture1025{n: a.n, root: root}
	f.source = filepath.Join(root, "source")
	f.parent = filepath.Join(root, "dest-parent")
	f.dest = filepath.Join(f.parent, fmt.Sprintf("node-%d", a.n+1))
	evidence := filepath.Join(root, "evidence")
	for _, dir := range []string{f.source, f.parent, evidence} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	f.manifest, f.invPath = filepath.Join(evidence, "manifest.json"), filepath.Join(evidence, "inventory.json")
	f.xRepl = contract.Configuration{ConfigServers: append(append([]contract.ConfigServer{}, base.ConfigServers...),
		contract.ConfigServer{ID: contract.ServerID(a.n + 1), Address: contract.ServerAddress(fmt.Sprintf("127.0.0.1:%d", 10000+a.n+1)), Suffrage: contract.Nonvoter})}

	snaps, err := NewFileSnapshot(f.source, 2)
	if err != nil {
		t.Fatal(err)
	}
	sink, err := snaps.Create(10, 2, 0, base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write(bytes.Repeat([]byte{'s'}, 64<<10)); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	configData, err := raft.EncodeConfiguration(f.xRepl)
	if err != nil {
		t.Fatal(err)
	}
	entries := []contract.LogEntry{{Index: 11, Term: 2, Type: contract.LogConfiguration, Data: configData}}
	cmd := c1025Cmd128KVC1(t)
	for i := 12; i <= 1034; i++ {
		entries = append(entries, contract.LogEntry{Index: i, Term: 2, Type: contract.LogCommand, Data: cmd})
	}
	state := contract.PersistentState{CurrentTerm: 3, VotedFor: -1, LastSnapshotIndex: 10, LastSnapshotTerm: 2,
		SnapshotID: sink.ID(), SnapshotConfigIndex: 0, SnapshotConfiguration: base}
	NewFileStorage(f.source).StoreState(contract.StateWrite{Mode: contract.ReplaceLog, State: state, Entries: entries})
	set, err := InspectRecoverySource(f.source)
	if err != nil {
		t.Fatal(err)
	}
	manifest := raft.RecoveryManifest{
		Version: 1, RequestID: "codec1025", SourceID: 1, ReplacementID: a.n + 1,
		ProgramRevision: "task-1025-1-fixture", CreatedUTC: time.Date(2026, 11, 17, 0, 0, 0, 0, time.UTC),
		Source: set, FirstLogIndex: 11, LastLogIndex: 1034,
		Checkpoint: raft.RecoveryStatus{Role: raft.Leader.String(), Term: 3, CommitIndex: 1034, AppliedIndex: 1034,
			Committed: f.xRepl, Latest: f.xRepl, CommittedIndex: 11, LatestIndex: 11},
	}
	raw := c1025WriteJSON(t, f.manifest, &manifest)
	f.inventory = replacementInventory{ManifestSHA256: replacementHash(raw), Provenance: "codec1025 fixture",
		RetiredID: 2, SourceStopped: true, QuorumVerified: true, ExclusivePaths: true}
	for _, s := range f.xRepl.ConfigServers {
		id := int(s.ID)
		dir := filepath.Join(root, "peers", fmt.Sprint(id))
		switch id {
		case 1:
			dir = f.source
		case a.n + 1:
			dir = f.dest
		}
		if id != a.n+1 {
			f.inventory.UsedIDs = append(f.inventory.UsedIDs, id)
		}
		f.inventory.Members = append(f.inventory.Members, replacementMember{ID: id, ConfigAddress: string(s.Address),
			RPCAddress: string(s.Address), Host: fmt.Sprintf("h%d", id), Directory: dir})
	}
	c1025WriteJSON(t, f.invPath, &f.inventory)
	return f
}

func c1025WriteJSON(t *testing.T, path string, value any) []byte {
	t.Helper()
	raw, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return raw
}

func (f *replacementFixture1025) prepareFlags() *configReplacementFlags {
	return &configReplacementFlags{Prepare: f.manifest, Source: f.source, Destination: f.dest, Inventory: f.invPath, ID: f.n + 1}
}

func (f *replacementFixture1025) rpcAddr(t *testing.T) net.Addr {
	t.Helper()
	addr, err := net.ResolveTCPAddr("tcp", fmt.Sprintf("127.0.0.1:%d", 10000+f.n+1))
	if err != nil {
		t.Fatal(err)
	}
	return addr
}

func (f *replacementFixture1025) startValues(t *testing.T) *configValues {
	return &configValues{Number: f.n + 1, DataDir: f.dest, MaintenanceStdin: true, RPCAddress: f.rpcAddr(t),
		Replacement: configReplacementFlags{Manifest: f.manifest, Inventory: f.invPath, ID: f.n + 1}}
}

func (f *replacementFixture1025) restartValues(t *testing.T) *configValues {
	return &configValues{Number: f.n + 1, DataDir: f.dest, MaintenanceStdin: true, RPCAddress: f.rpcAddr(t), Replacement: configReplacementFlags{ID: -1}}
}

// replacementTrace1025 считает операции replacementFileOps и записанные bytes.
type replacementTrace1025 struct {
	counts  map[string]int
	written int
}

type tracedReplacementFile struct {
	replacementFile
	trace *replacementTrace1025
}

func (f *tracedReplacementFile) Write(p []byte) (int, error) {
	f.trace.counts["Write"]++
	n, err := f.replacementFile.Write(p)
	f.trace.written += n
	return n, err
}

func (f *tracedReplacementFile) Sync() error {
	f.trace.counts["Sync"]++
	return f.replacementFile.Sync()
}

func (f *tracedReplacementFile) Close() error {
	f.trace.counts["Close"]++
	return f.replacementFile.Close()
}

func tracedReplacementOps(tr *replacementTrace1025) replacementFileOps {
	ops := replacementOps()
	return replacementFileOps{
		open: func(path string, flag int, mode os.FileMode) (replacementFile, error) {
			tr.counts["Open"]++
			f, err := ops.open(path, flag, mode)
			if err != nil {
				return nil, err
			}
			return &tracedReplacementFile{replacementFile: f, trace: tr}, nil
		},
		mkdirAll:  func(p string, m os.FileMode) error { tr.counts["MkdirAll"]++; return ops.mkdirAll(p, m) },
		mkdirTemp: func(d, p string) (string, error) { tr.counts["MkdirTemp"]++; return ops.mkdirTemp(d, p) },
		rename:    func(a, b string) error { tr.counts["Rename"]++; return ops.rename(a, b) },
		syncDir:   func(d string) error { tr.counts["SyncDir"]++; return ops.syncDir(d) },
	}
}

// runReplacementChain1025 — P→A→Rs в одном процессе через копию.
func runReplacementChain1025(t *testing.T, f *replacementFixture1025, ops replacementFileOps) error {
	t.Helper()
	if err := prepareReplacementUsing(f.prepareFlags(), ops); err != nil {
		return fmt.Errorf("prepare: %w", err)
	}
	if err := checkReplacementStartupUsing(f.startValues(t), ops); err != nil {
		return fmt.Errorf("activate: %w", err)
	}
	if err := checkReplacementStartupUsing(f.restartValues(t), ops); err != nil {
		return fmt.Errorf("restart: %w", err)
	}
	return nil
}

// c1025Tree — имена, режимы и SHA-256 bytes дерева; случайный суффикс
// временного каталога активации нормализуется.
func c1025Tree(t *testing.T, dir string) map[string]string {
	t.Helper()
	out := map[string]string{}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		for _, tmp := range []string{".activation-", ".preparing-"} {
			if i := strings.Index(rel, tmp); i >= 0 {
				rel = rel[:i] + tmp + "*"
			}
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		value := info.Mode().String()
		if d.Type().IsRegular() {
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(data)
			value += " " + hex.EncodeToString(sum[:])
		}
		out[rel] = value
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func c1025Leftovers(t *testing.T, dir, prefix string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), prefix) {
			out = append(out, e.Name())
		}
	}
	return out
}

func TestCodec1025Recovery(t *testing.T) {
	t.Run("replacement-chain", testReplacementChain1025)
	t.Run("replacement-negative", testReplacementNegative1025)
	t.Run("E2-E3-production", testReplacementProduction1025)
}

// c1025Umasks — закреплённые umask проверок режимов (ADR-13, SA-1220).
var c1025Umasks = []int{0o022, 0o077}

// c1025UnderUmasks исполняет fn при каждом закреплённом umask и
// восстанавливает прежний. Тест последовательный, параллельные тесты
// пакета в это время стоят на t.Parallel.
func c1025UnderUmasks(t *testing.T, fn func(t *testing.T, mask int)) {
	t.Helper()
	for _, mask := range c1025Umasks {
		t.Run(fmt.Sprintf("umask%04o", mask), func(t *testing.T) {
			old := c1025SetUmask(mask)
			if old < 0 {
				t.Skip("umask недоступен на этой платформе")
			}
			defer c1025SetUmask(old)
			fn(t, mask)
		})
	}
}

// c1025Activation проверяет единственный пустой .activation-* в dest и
// возвращает его имя: свежая успешная цепочка после A и после Rs.
func c1025Activation(t *testing.T, step, dest string) string {
	t.Helper()
	left := c1025Leftovers(t, dest, ".activation-")
	if len(left) != 1 {
		t.Fatalf("%s: activation dirs %v, want exactly one", step, left)
	}
	entries, err := os.ReadDir(filepath.Join(dest, left[0]))
	if err != nil || len(entries) != 0 {
		t.Fatalf("%s: activation dir %s not empty: %d entries, %v", step, left[0], len(entries), err)
	}
	return left[0]
}

// c1025FileModes требует mode 0600 у каждого обычного файла dest; это
// режим writeReplacementFile, а не сохранение режима источника.
func c1025FileModes(t *testing.T, step, dest string) {
	t.Helper()
	err := filepath.WalkDir(dest, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.Mode().Perm() != 0o600 {
			return fmt.Errorf("%s mode %v", path, info.Mode())
		}
		return nil
	})
	if err != nil {
		t.Fatalf("%s: %v", step, err)
	}
}

// c1025AfterPrepare — остатки на свежем успешном пути после P.
func c1025AfterPrepare(t *testing.T, step string, f *replacementFixture1025) {
	t.Helper()
	if left := c1025Leftovers(t, f.parent, "."+filepath.Base(f.dest)+".preparing-"); len(left) != 0 {
		t.Fatalf("%s: preparing leftovers %v", step, left)
	}
	if left := c1025Leftovers(t, f.dest, ".activation-"); len(left) != 0 {
		t.Fatalf("%s: activation dir before A: %v", step, left)
	}
	c1025FileModes(t, step, f.dest)
}

// testReplacementChain1025: полная цепочка на трёх опорах, проверки после
// t1 и trace replacementFileOps (базовый вариант с прежними readers).
func testReplacementChain1025(t *testing.T) {
	c1025UnderUmasks(t, func(t *testing.T, mask int) {
		for _, anchor := range []string{"Q3", "Q25", "Q1000"} {
			f := newReplacementFixture1025(t, t.TempDir(), anchor)
			sourceBefore := c1025Tree(t, f.source)
			tr := &replacementTrace1025{counts: map[string]int{}}
			ops := tracedReplacementOps(tr)
			if err := prepareReplacementUsing(f.prepareFlags(), ops); err != nil {
				t.Fatalf("%s: prepare: %v", anchor, err)
			}
			c1025AfterPrepare(t, anchor+" P", f)
			if err := checkReplacementStartupUsing(f.startValues(t), ops); err != nil {
				t.Fatalf("%s: activate: %v", anchor, err)
			}
			afterA := c1025Activation(t, anchor+" A", f.dest)
			if err := checkReplacementStartupUsing(f.restartValues(t), ops); err != nil {
				t.Fatalf("%s: restart: %v", anchor, err)
			}
			if afterRs := c1025Activation(t, anchor+" Rs", f.dest); afterRs != afterA {
				t.Fatalf("%s: restart changed activation dir %s -> %s", anchor, afterA, afterRs)
			}
			c1025FileModes(t, anchor+" Rs", f.dest)
			if !reflect.DeepEqual(c1025Tree(t, f.source), sourceBefore) {
				t.Fatalf("%s: source changed", anchor)
			}
			dest := c1025Tree(t, f.dest)
			var marker replacementMarker
			raw, err := os.ReadFile(filepath.Join(f.dest, replacementMarkerName))
			if err != nil || json.Unmarshal(raw, &marker) != nil || marker.State != replacementActivated {
				t.Fatalf("%s: marker %s, %v", anchor, raw, err)
			}
			// Bytes совпадают с источником; режимы проверены выше.
			for name, value := range sourceBefore {
				_, wantSum, _ := strings.Cut(value, " ")
				_, gotSum, _ := strings.Cut(dest[name], " ")
				if name != "." && (gotSum != wantSum || dest[name] == "") {
					t.Fatalf("%s: dest %s = %q, source %q", anchor, name, dest[name], value)
				}
			}
			t.Logf("umask %04o %s: trace %v written=%d activation=%s", mask, anchor, tr.counts, tr.written, afterA)
		}
	})
}

// replacementNegative1025 — фиксированный отрицательный набор E2.
var replacementNegative1025 = map[string]func(t *testing.T, f *replacementFixture1025){
	"hash-mismatch": func(t *testing.T, f *replacementFixture1025) {
		f.inventory.ManifestSHA256 = strings.Repeat("0", 64)
		c1025WriteJSON(t, f.invPath, &f.inventory)
	},
	"dest-exists": func(t *testing.T, f *replacementFixture1025) {
		if err := os.Mkdir(f.dest, 0o700); err != nil {
			t.Fatal(err)
		}
	},
	"id-used": func(t *testing.T, f *replacementFixture1025) {
		f.inventory.UsedIDs = append(f.inventory.UsedIDs, f.n+1)
		c1025WriteJSON(t, f.invPath, &f.inventory)
	},
	"no-nonvoter": func(t *testing.T, f *replacementFixture1025) {
		var m raft.RecoveryManifest
		raw, err := os.ReadFile(f.manifest)
		if err != nil || json.Unmarshal(raw, &m) != nil {
			t.Fatal(err)
		}
		for i := range m.Checkpoint.Committed.ConfigServers {
			m.Checkpoint.Committed.ConfigServers[i].Suffrage = contract.Voter
		}
		m.Checkpoint.Latest = m.Checkpoint.Committed
		f.inventory.ManifestSHA256 = replacementHash(c1025WriteJSON(t, f.manifest, &m))
		c1025WriteJSON(t, f.invPath, &f.inventory)
	},
	"changed-file": func(t *testing.T, f *replacementFixture1025) {
		path := filepath.Join(f.source, _logFileName)
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		data[len(data)-1] ^= 0xff
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	},
}

func testReplacementNegative1025(t *testing.T) {
	for name, spoil := range replacementNegative1025 {
		f := newReplacementFixture1025(t, t.TempDir(), "Q3")
		spoil(t, f)
		err := prepareReplacementUsing(f.prepareFlags(), replacementOps())
		if err == nil {
			t.Fatalf("%s: prepare succeeded", name)
		}
		t.Logf("%s: %v", name, err)
	}
}

// c1025CopyTree копирует дерево с точными режимами: независимая копия
// входов для программы, к которой копия цепочки не прикасалась.
func c1025CopyTree(t *testing.T, from, to string) {
	t.Helper()
	err := filepath.WalkDir(from, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(from, path)
		if err != nil {
			return err
		}
		target := filepath.Join(to, rel)
		info, err := d.Info()
		if err != nil {
			return err
		}
		switch {
		case d.IsDir():
			if err := os.MkdirAll(target, 0o700); err != nil {
				return err
			}
		case d.Type().IsRegular():
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			if err := os.WriteFile(target, data, 0o600); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unexpected entry %s %v", path, info.Mode())
		}
		return os.Chmod(target, info.Mode().Perm())
	})
	if err != nil {
		t.Fatal(err)
	}
}

// c1025Reset возвращает корень к нетронутой копии входов.
func c1025Reset(t *testing.T, root, pristine string) {
	t.Helper()
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	c1025CopyTree(t, pristine, root)
}

// c1025LogTree пишет в журнал теста дерево программы как свидетельство E2.
func c1025LogTree(t *testing.T, label string, tree map[string]string) {
	t.Helper()
	names := make([]string, 0, len(tree))
	for name := range tree {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		t.Logf("E2-evidence %s %s %s", label, name, tree[name])
	}
}

// testReplacementProduction1025 — E2 и E3: программа узла из HEAD.
// Копия и программа получают независимые побайтно одинаковые входы на
// одних путях: корень восстанавливается из нетронутой копии перед каждым
// исполнителем (абсолютные пути входят в manifest и marker). E3
// останавливает программу занятым RPC-портом: после активации
// startMaintenance выполняет только чтение набора, открытие хранилища
// снимков и создание транспорта, которое и завершается ошибкой.
func testReplacementProduction1025(t *testing.T) {
	bin := os.Getenv(c1025BinaryEnv)
	if bin == "" {
		t.Skipf("%s не задан: E2/E3 не выполняются", c1025BinaryEnv)
	}
	c1025UnderUmasks(t, func(t *testing.T, mask int) {
		for _, anchor := range []string{"Q3", "Q25", "Q1000"} {
			t.Run(anchor, func(t *testing.T) { testReplacementProductionAnchor(t, bin, anchor, mask) })
		}
		t.Run("E2-negative", func(t *testing.T) { testReplacementProductionNegative(t, bin) })
	})
}

// testReplacementProductionNegative: у каждой отрицательной ветви свой
// остаток. Все ветви набора отказывают до mkdirTemp, поэтому ожидается
// неизменное дерево родителя и источника, одинаковое у копии и программы.
func testReplacementProductionNegative(t *testing.T, bin string) {
	names := make([]string, 0, len(replacementNegative1025))
	for name := range replacementNegative1025 {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		root := t.TempDir()
		f := newReplacementFixture1025(t, root, "Q3")
		replacementNegative1025[name](t, f)
		pristine := filepath.Join(t.TempDir(), "pristine")
		c1025CopyTree(t, root, pristine)
		parentBefore, sourceBefore := c1025Tree(t, f.parent), c1025Tree(t, f.source)

		copyErr := prepareReplacementUsing(f.prepareFlags(), replacementOps())
		copyParent, copySource := c1025Tree(t, f.parent), c1025Tree(t, f.source)
		c1025Reset(t, root, pristine)
		out, code := c1025Run(t, bin, f.prepareArgs()...)
		if copyErr == nil || code == 0 || !strings.Contains(out, copyErr.Error()) {
			t.Fatalf("%s: copy %v; production rc=%d %s", name, copyErr, code, out)
		}
		c1025SameTree(t, name+" parent copy/production", copyParent, c1025Tree(t, f.parent))
		c1025SameTree(t, name+" source copy/production", copySource, c1025Tree(t, f.source))
		c1025SameTree(t, name+" parent before/after", parentBefore, copyParent)
		c1025SameTree(t, name+" source before/after", sourceBefore, copySource)
		t.Logf("%s: rc=%d error %q; parent entries %d unchanged", name, code, copyErr, len(copyParent))
	}
}

func testReplacementProductionAnchor(t *testing.T, bin, anchor string, mask int) {
	root := t.TempDir()
	f := newReplacementFixture1025(t, root, anchor)
	pristine := filepath.Join(t.TempDir(), "pristine")
	c1025CopyTree(t, root, pristine)
	sourceBefore := c1025Tree(t, f.source)
	// Копия: подготовка, активация, restart; деревья после каждого шага.
	if err := prepareReplacementUsing(f.prepareFlags(), replacementOps()); err != nil {
		t.Fatal(err)
	}
	c1025AfterPrepare(t, "copy P", f)
	copyP := c1025Tree(t, f.dest)
	if err := checkReplacementStartupUsing(f.startValues(t), replacementOps()); err != nil {
		t.Fatal(err)
	}
	copyActivation := c1025Activation(t, "copy A", f.dest)
	copyA := c1025Tree(t, f.dest)
	if err := checkReplacementStartupUsing(f.restartValues(t), replacementOps()); err != nil {
		t.Fatal(err)
	}
	if got := c1025Activation(t, "copy Rs", f.dest); got != copyActivation {
		t.Fatalf("copy Rs changed activation dir %s -> %s", copyActivation, got)
	}
	copyRs := c1025Tree(t, f.dest)
	copyParent := c1025Tree(t, f.parent)
	c1025Reset(t, root, pristine)
	if !reflect.DeepEqual(c1025Tree(t, f.source), sourceBefore) {
		t.Fatal("pristine copy differs from source")
	}
	label := fmt.Sprintf("umask%04o %s", mask, anchor)
	// E2: подготовка программой.
	out, code := c1025Run(t, bin, f.prepareArgs()...)
	if code != 0 {
		t.Fatalf("E2 prepare rc=%d: %s", code, out)
	}
	c1025AfterPrepare(t, "E2 P", f)
	prodP := c1025Tree(t, f.dest)
	c1025SameTree(t, "E2 prepare", copyP, prodP)
	c1025LogTree(t, label+" P", prodP)
	// E3: первый maintenance-старт и restart при занятом RPC-порте.
	listener, err := net.Listen("tcp", f.rpcAddr(t).String())
	if err != nil {
		t.Fatalf("E3 needs port %s: %v", f.rpcAddr(t), err)
	}
	defer func() { _ = listener.Close() }()
	var prodActivation string
	for step, args := range [][]string{f.startArgs(), f.restartArgs()} {
		out, code := c1025Run(t, bin, args...)
		if code == 0 || !strings.Contains(out, "address already in use") {
			t.Fatalf("E3 step %d: process did not stop at transport: rc=%d %s", step, code, out)
		}
		want, name := copyA, "A"
		if step == 1 {
			want, name = copyRs, "Rs"
		}
		got := c1025Activation(t, "E3 "+name, f.dest)
		if step == 0 {
			prodActivation = got
		} else if got != prodActivation {
			t.Fatalf("E3 Rs changed activation dir %s -> %s", prodActivation, got)
		}
		c1025FileModes(t, "E3 "+name, f.dest)
		tree := c1025Tree(t, f.dest)
		c1025SameTree(t, "E3 "+name, want, tree)
		c1025LogTree(t, label+" "+name, tree)
	}
	c1025SameTree(t, "E3 parent", copyParent, c1025Tree(t, f.parent))
	c1025LogTree(t, label+" parent", c1025Tree(t, f.parent))
	if !reflect.DeepEqual(c1025Tree(t, f.source), sourceBefore) {
		t.Fatal("source changed")
	}
}

func c1025SameTree(t *testing.T, step string, want, got map[string]string) {
	t.Helper()
	if reflect.DeepEqual(want, got) {
		return
	}
	var lines []string
	for k := range want {
		if want[k] != got[k] {
			lines = append(lines, fmt.Sprintf("%s: copy %q production %q", k, want[k], got[k]))
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			lines = append(lines, fmt.Sprintf("%s: only production %q", k, got[k]))
		}
	}
	sort.Strings(lines)
	t.Fatalf("%s: trees differ:\n%s", step, strings.Join(lines, "\n"))
}

func (f *replacementFixture1025) prepareArgs() []string {
	return []string{"-prepare-replacement", f.manifest, "-replacement-source", f.source, "-replacement-destination", f.dest,
		"-replacement-inventory", f.invPath, "-replacement-id", fmt.Sprint(f.n + 1)}
}

func (f *replacementFixture1025) startArgs() []string {
	return []string{"-maintenance-stdin", "-number", fmt.Sprint(f.n + 1), "-data-dir", f.dest,
		"-rpc-addr", fmt.Sprintf("127.0.0.1:%d", 10000+f.n+1), "-replacement-manifest", f.manifest,
		"-replacement-inventory", f.invPath, "-replacement-id", fmt.Sprint(f.n + 1)}
}

func (f *replacementFixture1025) restartArgs() []string {
	return []string{"-maintenance-stdin", "-number", fmt.Sprint(f.n + 1), "-data-dir", f.dest,
		"-rpc-addr", fmt.Sprintf("127.0.0.1:%d", 10000+f.n+1)}
}

// c1025Run запускает программу с пустым stdin и пределом времени.
func c1025Run(t *testing.T, bin string, args ...string) (string, int) {
	t.Helper()
	cmd := exec.Command(bin, args...)
	cmd.Dir = t.TempDir()
	cmd.Stdin = bytes.NewReader(nil)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		var exit *exec.ExitError
		if err != nil && !errors.As(err, &exit) {
			t.Fatal(err)
		}
		return out.String(), cmd.ProcessState.ExitCode()
	case <-time.After(60 * time.Second):
		_ = cmd.Process.Kill()
		<-done
		t.Fatalf("process %v did not exit: %s", args, out.String())
		return "", -1
	}
}
