package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

const sOnlyImportCase = "T1025-R-S-only-Q1000-import"

// sOnlyImportFixture закрепляет имя снимка для одинаковых входов обоих вариантов.
func sOnlyImportFixture(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	snapshots, err := NewFileSnapshot(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	cfg := c1025Config(c1025QServers("N", 1000, "D240"))
	sink, err := snapshots.Create(10, 2, 0, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write(bytes.Repeat([]byte{'s'}, 64<<10)); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	const id = "10-2-00000000000000000001"
	changeUpgradeMeta(t, dir, sink.ID(), func(m *fileSnapshotMeta) { m.ID = id })
	if err := os.Rename(filepath.Join(dir, _snapshotsSubdir, sink.ID()), filepath.Join(dir, _snapshotsSubdir, id)); err != nil {
		t.Fatal(err)
	}
	store := NewFileStorage(dir)
	store.RewriteLog(fixtureEntries(1024))
	for key, state := range map[string]contract.PersistentState{
		stateTermKey: {CurrentTerm: 3}, stateVoteKey: {VotedFor: -1},
		stateSnapshotIndexKey: {LastSnapshotIndex: 10}, stateSnapshotTermKey: {LastSnapshotTerm: 2},
	} {
		raw, err := stateScalar(state, key)
		if err != nil {
			t.Fatal(err)
		}
		store.Set(key, raw)
	}
	return dir
}

func sOnlyClone(t *testing.T, tree map[string][]byte) string {
	t.Helper()
	dir := t.TempDir()
	for name, data := range tree {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func sOnlyTreeHash(t *testing.T, tree map[string][]byte) string {
	t.Helper()
	data, err := json.Marshal(tree)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func sOnlyImport(dir, variant string, seam writeSeam) error {
	switch variant {
	case "base":
		return upgradeFileStorageV3(dir, nil, seam)
	case "cand":
		if err := sOnlyUpgradeStorage(dir, nil, seam); err != nil {
			return fmt.Errorf("upgrade storage %s: %w; keep the cluster stopped, preserve a full copy and inspect the source before retrying", dir, err)
		}
		return nil
	default:
		return fmt.Errorf("unknown scalar import variant %q", variant)
	}
}

func measureSOnlyImport(t *testing.T, env *measureEnv, raw *measureRaw) (*measureRaw, error) {
	if env.Mode != "timing" {
		return nil, fmt.Errorf("scalar import requires timing mode, got %q", env.Mode)
	}
	dir := sOnlyImportFixture(t)
	raw.InputSHA = sOnlyTreeHash(t, upgradeTree(t, dir))
	writes := newCountingWriteSeam(defaultWriteSeam())
	interval := &measureHeap{}
	interval.begin()
	err := sOnlyImport(dir, env.Variant, writes.seam())
	interval.end(raw)
	if err != nil {
		return nil, err
	}
	tree := upgradeTree(t, dir)
	// Проверка результата находится за пределами измеряемого интервала.
	if _, err := InspectRecoverySource(dir); err != nil {
		return nil, err
	}
	raw.OutputSHA = sOnlyTreeHash(t, tree)
	raw.Bytes = len(tree[_logFileName])
	raw.OutputBytes = raw.Bytes
	raw.BOP, raw.AllocsOp = float64(raw.TotalAlloc), float64(raw.Mallocs)
	raw.IO, raw.IOOps = ioCounts(writes.counts), writes.counts
	raw.Operation = "R-import/S-only"
	return raw, nil
}

func TestCodec1025SOnlyImport(t *testing.T) {
	tree := upgradeTree(t, sOnlyImportFixture(t))
	if got := sOnlyTreeHash(t, upgradeTree(t, sOnlyImportFixture(t))); got != sOnlyTreeHash(t, tree) {
		t.Fatal("import fixture is not deterministic")
	}
	var wantTree map[string][]byte
	var wantCounts map[string]int
	var wantState contract.PersistentState
	var wantEntries []contract.LogEntry
	for _, variant := range []string{"base", "cand"} {
		dir := sOnlyClone(t, tree)
		writes := newCountingWriteSeam(defaultWriteSeam())
		if err := sOnlyImport(dir, variant, writes.seam()); err != nil {
			t.Fatal(err)
		}
		gotTree := upgradeTree(t, dir)
		state, entries, err := NewFileStorage(dir).LoadState()
		if err != nil {
			t.Fatal(err)
		}
		if variant == "base" {
			wantTree, wantCounts, wantState, wantEntries = gotTree, writes.counts, state, entries
		} else if !reflect.DeepEqual(gotTree, wantTree) || !reflect.DeepEqual(writes.counts, wantCounts) || !reflect.DeepEqual(state, wantState) || !reflect.DeepEqual(entries, wantEntries) {
			t.Fatal("scalar import differs in bytes, I/O, state or entries")
		}
		if _, err := InspectRecoverySource(dir); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, stateTermKey+_dataFileSuffix), []byte("invalid archived scalar"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := sOnlyImport(dir, variant, defaultWriteSeam()); err != nil {
			t.Fatalf("repeat import: %v", err)
		}
		assertUpgradeState(t, dir, state, entries)
	}
	t.Logf("input_sha256=%s output_sha256=%s io=%v", sOnlyTreeHash(t, tree), sOnlyTreeHash(t, wantTree), wantCounts)
}

func TestCodec1025SOnlyImportRejects(t *testing.T) {
	tree := upgradeTree(t, sOnlyImportFixture(t))
	for _, failure := range []string{"truncated", "second", "missing-term", "missing-vote", "unpaired-snapshot"} {
		t.Run(failure, func(t *testing.T) {
			for _, variant := range []string{"base", "cand"} {
				dir := sOnlyClone(t, tree)
				switch failure {
				case "truncated":
					NewFileStorage(dir).Set(stateTermKey, []byte{3, 4, 0})
				case "second":
					NewFileStorage(dir).Set(stateTermKey, append(gsi1Encode(3), gsi1Encode(4)...))
				default:
					key := stateTermKey
					if failure == "missing-vote" {
						key = stateVoteKey
					}
					if failure == "unpaired-snapshot" {
						key = stateSnapshotTermKey
					}
					if err := os.Remove(filepath.Join(dir, key+_dataFileSuffix)); err != nil {
						t.Fatal(err)
					}
				}
				before := upgradeTree(t, dir)
				if err := sOnlyImport(dir, variant, defaultWriteSeam()); err == nil {
					t.Fatal("invalid source accepted")
				}
				if !reflect.DeepEqual(before, upgradeTree(t, dir)) {
					t.Fatal("rejected source was modified")
				}
			}
		})
	}
}

func TestCodec1025SOnlyImportScalarCorpus(t *testing.T) {
	// Проверяем разбор отдельно от допустимости состояния Raft.
	for _, value := range c1025StoreScalarValues {
		dir, _, _ := upgradeFixture(t, false)
		changeUpgradeScalar(t, dir, stateTermKey, value)
		load := func() *FileStorage {
			fs := newFileStorage(dir, defaultWriteSeam(), defaultReadSeam())
			if err := fs.loadAll(); err != nil {
				t.Fatal(err)
			}
			return fs
		}
		a, ae := readUpgradeSource(load(), nil)
		b, be := sOnlyReadUpgradeSource(load(), nil)
		if (ae == nil) != (be == nil) || (ae == nil && !reflect.DeepEqual(a, b)) {
			t.Fatalf("scalar %d: state or rejection differs", value)
		}
	}
}
