package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/gob"
	"encoding/hex"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// c1025SharedFiles — файлы с общим текстом прототипов; копии в соседних
// пакетах должны совпадать после строки package.
var c1025SharedFiles = map[string][]string{
	"codec1025_shared_test.go":        {"../../../codec1025_shared_test.go"},
	"codec1025_corpus_shared_test.go": {"../../../codec1025_corpus_shared_test.go", "../transp/codec1025_corpus_shared_test.go"},
}

// TestCodec1025Config в хранилище сверяет дубли общего текста по SHA-256
// и эталонные bytes CFC1, выписанные вручную.
func TestCodec1025Config(t *testing.T) {
	for own, copies := range c1025SharedFiles {
		want := c1025BodyHash(t, own)
		for _, other := range copies {
			if got := c1025BodyHash(t, other); got != want {
				t.Fatalf("%s differs from %s: %s != %s", other, own, got, want)
			}
		}
		t.Logf("%s body sha256 %s", own, want)
	}
	golden := map[string]contract.Configuration{
		"00434643310000000000000000": {},
		"0043464331000000000000000100000000000000010000000000000001000000000000000161": {
			ConfigServers: []contract.ConfigServer{{ID: 1, Address: "a", Suffrage: contract.Voter}},
		},
	}
	for want, cfg := range golden {
		got, err := cfc1Encode(cfg)
		if err != nil || hex.EncodeToString(got) != want {
			t.Fatalf("encode = %x, %v; want %s", got, err, want)
		}
	}
}

// c1025BodyHash — SHA-256 текста файла без первой строки package.
func c1025BodyHash(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		t.Fatal(err)
	}
	_, body, ok := strings.Cut(string(data), "\n")
	if !ok {
		t.Fatalf("%s: no package line", path)
	}
	sum := sha256.Sum256([]byte(body))
	return hex.EncodeToString(sum[:])
}

var c1025StoreScalarValues = []int{-1, 0, 1, 63, 64, 127, 128, math.MaxInt32, math.MaxInt64, math.MinInt64}

var c1025ScalarKeys = map[string]string{
	"term": stateTermKey, "vote": stateVoteKey, "snapshotIndex": stateSnapshotIndexKey, "snapshotTerm": stateSnapshotTermKey,
}

// TestCodec1025Scalar в хранилище: bytes Get атомарного хранилища равны
// кандидату; Set/Get обычных хранилищ переносят bytes без изменений.
func TestCodec1025Scalar(t *testing.T) {
	for field, key := range c1025ScalarKeys {
		for _, v := range c1025StoreScalarValues {
			state := c1025StateWith(key, v)
			prod, err := stateScalar(state, key)
			if err != nil {
				t.Fatal(err)
			}
			if cand := gsi1Encode(v); !bytes.Equal(prod, cand) {
				t.Fatalf("%s=%d: stateScalar %x, gsi1 %x", field, v, prod, cand)
			}
			c1025CheckPassThrough(t, key, prod)
		}
	}
	t.Run("upgrade-strict", testScalarUpgradeStrict)
	t.Run("corpus", testStoreScalarCorpus)
}

func c1025StateWith(key string, v int) contract.PersistentState {
	var state contract.PersistentState
	switch key {
	case stateTermKey:
		state.CurrentTerm = v
	case stateVoteKey:
		state.VotedFor = v
	case stateSnapshotIndexKey:
		state.LastSnapshotIndex = v
	default:
		state.LastSnapshotTerm = v
	}
	return state
}

// c1025CheckPassThrough: MapL и FileL (Set/Get, затем новое открытие)
// возвращают ровно записанные bytes.
func c1025CheckPassThrough(t *testing.T, key string, value []byte) {
	t.Helper()
	ms := NewMapStorage()
	ms.Set(key, value)
	if got, ok := ms.Get(key); !ok || !bytes.Equal(got, value) {
		t.Fatalf("MapL %s: %x", key, got)
	}
	dir := t.TempDir()
	fs := NewFileStorage(dir)
	fs.Set(key, value)
	if got, ok := fs.Get(key); !ok || !bytes.Equal(got, value) {
		t.Fatalf("FileL-Set/Get %s: %x", key, got)
	}
	reopened := NewFileStorage(dir)
	if got, ok := reopened.Get(key); !ok || !bytes.Equal(got, value) {
		t.Fatalf("FileL reopen %s: %x", key, got)
	}
}

// testScalarUpgradeStrict: строгая политика импорта (ровно одно значение)
// совпадает с прежним разбором upgrade на тех же bytes.
func testScalarUpgradeStrict(t *testing.T) {
	inputs := [][]byte{gsi1Encode(5), append(gsi1Encode(5), gsi1Encode(6)...), {0x03, 0x04, 0x00}, nil}
	for _, data := range inputs {
		// Прежний разбор upgrade: одно значение, затем io.EOF.
		var want int
		decoder := gob.NewDecoder(bytes.NewReader(data))
		wantErr := decoder.Decode(&want)
		if wantErr == nil {
			var extra any
			if err := decoder.Decode(&extra); err != io.EOF {
				wantErr = errGSI1Trailing
			}
		}
		got, gotErr := gsi1DecodeScalar(data, true)
		if (gotErr == nil) != (wantErr == nil) || (gotErr == nil && got != want) {
			t.Fatalf("%x: gsi1 = %d, %v; upgrade = %d, %v", data, got, gotErr, want, wantErr)
		}
	}
}

func testStoreScalarCorpus(t *testing.T) {
	rows := c1025Rows(c1025LoadCorpus(t), "./pkg/raft/store", "TestCodec1025Scalar")
	checked := 0
	for _, row := range rows {
		if !strings.HasPrefix(row.CaseID, "S-path-") || row.ExpectedHex == "" {
			continue
		}
		parts := strings.Split(row.Params, ";")
		field := strings.TrimPrefix(parts[0], "field=")
		value, err := strconv.Atoi(strings.TrimPrefix(parts[1], "value="))
		if err != nil {
			t.Fatalf("%s: %v", row.CaseID, err)
		}
		key, ok := c1025ScalarKeys[field]
		if !ok {
			t.Fatalf("%s: unknown field %s", row.CaseID, field)
		}
		prod, err := stateScalar(c1025StateWith(key, value), key)
		if err != nil || hex.EncodeToString(prod) != row.ExpectedHex || hex.EncodeToString(gsi1Encode(value)) != row.ExpectedHex {
			t.Fatalf("%s: bytes differ from corpus %s", row.CaseID, row.ExpectedHex)
		}
		checked++
	}
	t.Logf("checked %d S-path rows of %d assigned rows", checked, len(rows))
}
