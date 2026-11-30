package kvservice

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/csv"
	"encoding/gob"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const (
	kvs1HeaderSize  = 13
	kvs1MinPairSize = 16
)

var kvs1Magic = []byte{0x00, 'K', 'V', 'S', '1'}

var (
	errKVS1Short    = errors.New("kvs1: truncated input")
	errKVS1Magic    = errors.New("kvs1: bad magic")
	errKVS1Count    = errors.New("kvs1: pair count exceeds input")
	errKVS1Length   = errors.New("kvs1: string length exceeds input")
	errKVS1Order    = errors.New("kvs1: keys are not strictly increasing")
	errKVS1Trailing = errors.New("kvs1: trailing data")
	errKVS1Oversize = errors.New("kvs1: encoded size overflows int")
)

// kvs1Encode пишет пары в байтовом порядке ключа. Сортируется копия
// списка ключей; map не изменяется.
func kvs1Encode(data map[string]string) ([]byte, error) {
	keys := slices.Sorted(maps.Keys(data))
	size := kvs1HeaderSize
	for _, k := range keys {
		record := len(k) + len(data[k])
		if record < 0 || record > math.MaxInt-kvs1MinPairSize || size > math.MaxInt-kvs1MinPairSize-record {
			return nil, errKVS1Oversize
		}
		size += kvs1MinPairSize + record
	}
	out := make([]byte, 0, size)
	out = append(out, kvs1Magic...)
	out = binary.BigEndian.AppendUint64(out, uint64(len(keys)))
	for _, k := range keys {
		v := data[k]
		out = binary.BigEndian.AppendUint64(out, uint64(len(k)))
		out = append(out, k...)
		out = binary.BigEndian.AppendUint64(out, uint64(len(v)))
		out = append(out, v...)
	}
	return out, nil
}

// kvs1Decode строит новую map; при ошибке возвращает nil.
func kvs1Decode(data []byte) (map[string]string, error) {
	if len(data) < len(kvs1Magic) {
		return nil, errKVS1Short
	}
	if !bytes.Equal(data[:len(kvs1Magic)], kvs1Magic) {
		return nil, errKVS1Magic
	}
	if len(data) < kvs1HeaderSize {
		return nil, errKVS1Short
	}
	count := binary.BigEndian.Uint64(data[5:13])
	rest := data[kvs1HeaderSize:]
	if count > uint64(len(rest))/kvs1MinPairSize {
		return nil, errKVS1Count
	}
	out := make(map[string]string, int(count))
	var last string
	for i := range count {
		key, next, err := kvs1String(rest)
		if err != nil {
			return nil, err
		}
		value, next, err := kvs1String(next)
		if err != nil {
			return nil, err
		}
		if i > 0 && key <= last {
			return nil, errKVS1Order
		}
		out[key], last, rest = value, key, next
	}
	if len(rest) != 0 {
		return nil, errKVS1Trailing
	}
	return out, nil
}

func kvs1String(data []byte) (string, []byte, error) {
	if len(data) < 8 {
		return "", nil, errKVS1Short
	}
	n := binary.BigEndian.Uint64(data[:8])
	data = data[8:]
	if n > uint64(len(data)) {
		return "", nil, errKVS1Length
	}
	return string(data[:int(n)]), data[int(n):], nil
}

// snapshot1025 — копия DataStore.Snapshot с кодеком KVS1 под тем же ds.mu.
func (ds *DataStore) snapshot1025() ([]byte, error) {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	return kvs1Encode(ds.data)
}

// restore1025 — копия DataStore.Restore с кодеком KVS1; при ошибке map
// остаётся новой пустой, как у прежнего пути после неудачного gob.
func (ds *DataStore) restore1025(data []byte) error {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	ds.data = make(map[string]string)
	decoded, err := kvs1Decode(data)
	if err != nil {
		return err
	}
	ds.data = decoded
	return nil
}

const kvAlpha = "abcdefghijklmnopqrstuvwxyz"

// kvPairs — пары корпуса K: ключ — номер с ведущими нулями, value[j] =
// ALPHA[(i+j) mod 26].
func kvPairs(pairs, keyLen, valueLen int) map[string]string {
	out := make(map[string]string, pairs)
	var b strings.Builder
	for i := range pairs {
		b.Reset()
		for j := range valueLen {
			b.WriteByte(kvAlpha[(i+j)%26])
		}
		key := strconv.Itoa(i)
		if len(key) < keyLen {
			key = strings.Repeat("0", keyLen-len(key)) + key
		}
		out[key] = b.String()
	}
	return out
}

// kvCanon — независимое ожидаемое X: отсортированные пары до кодека.
func kvCanon(data map[string]string) string {
	h := sha256.New()
	h.Write([]byte("KVpairs/v1\n"))
	for _, k := range slices.Sorted(maps.Keys(data)) {
		h.Write([]byte(k + "\x00" + data[k] + "\n"))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func kvMustHex(t *testing.T, s string) []byte {
	t.Helper()
	out, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestCodec1025KV(t *testing.T) {
	t.Run("golden", testKVS1Golden)
	t.Run("insertion-order", testKVS1InsertionOrder)
	t.Run("malformed", testKVS1Malformed)
	t.Run("cross-reject", testKVS1CrossReject)
	t.Run("datastore-paths", testKVS1DataStore)
	t.Run("corpus", testKVS1Corpus)
}

func testKVS1Golden(t *testing.T) {
	golden := []struct {
		data map[string]string
		hex  string
	}{
		{nil, "004b565331 0000000000000000"},
		{map[string]string{}, "004b565331 0000000000000000"},
		{map[string]string{"a": "b"}, "004b565331 0000000000000001 0000000000000001 61 0000000000000001 62"},
		{map[string]string{"": ""}, "004b565331 0000000000000001 0000000000000000 0000000000000000"},
		{map[string]string{"b": "1", "a": "2"}, "004b565331 0000000000000002 0000000000000001 61 0000000000000001 32" +
			" 0000000000000001 62 0000000000000001 31"},
	}
	for _, g := range golden {
		want := kvMustHex(t, g.hex)
		got, err := kvs1Encode(g.data)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("encode(%v) = %x, %v; want %x", g.data, got, err, want)
		}
		back, err := kvs1Decode(want)
		if err != nil || kvCanon(back) != kvCanon(g.data) {
			t.Fatalf("decode(%x) = %v, %v", want, back, err)
		}
	}
}

// testKVS1InsertionOrder: два порядка вставки дают равные bytes, map не
// изменяется кодированием.
func testKVS1InsertionOrder(t *testing.T) {
	pairs := kvPairs(1000, 16, 16)
	keys := slices.Sorted(maps.Keys(pairs))
	asc, desc := NewDataStore(), NewDataStore()
	for _, k := range keys {
		asc.Put(k, pairs[k])
	}
	for i := len(keys) - 1; i >= 0; i-- {
		desc.Put(keys[i], pairs[keys[i]])
	}
	a, errA := asc.snapshot1025()
	d, errD := desc.snapshot1025()
	if errA != nil || errD != nil || !bytes.Equal(a, d) {
		t.Fatalf("insertion order changes bytes: %v %v", errA, errD)
	}
	if kvCanon(asc.data) != kvCanon(pairs) {
		t.Fatal("snapshot changed the map")
	}
}

func testKVS1Malformed(t *testing.T) {
	good := kvMustHex(t, "004b565331 0000000000000002 0000000000000001 61 0000000000000001 32 0000000000000001 62 0000000000000001 31")
	for n := range len(good) {
		if m, err := kvs1Decode(good[:n]); err == nil || m != nil {
			t.Fatalf("truncation at %d accepted", n)
		}
	}
	pair := func(k, v string) []byte {
		out := binary.BigEndian.AppendUint64(nil, uint64(len(k)))
		out = append(out, k...)
		out = binary.BigEndian.AppendUint64(out, uint64(len(v)))
		return append(out, v...)
	}
	header := func(count uint64) []byte { return binary.BigEndian.AppendUint64(bytes.Clone(kvs1Magic), count) }
	cases := map[string]struct {
		data []byte
		want error
	}{
		"duplicate-key":   {slices.Concat(header(2), pair("a", "1"), pair("a", "2")), errKVS1Order},
		"order-violation": {slices.Concat(header(2), pair("b", "1"), pair("a", "2")), errKVS1Order},
		"count-beyond":    {slices.Concat(header(3), pair("a", "1"), pair("b", "2")), errKVS1Count},
		"count-MaxUint64": {header(math.MaxUint64), errKVS1Count},
		"len-MaxUint64":   {slices.Concat(header(1), binary.BigEndian.AppendUint64(nil, math.MaxUint64), make([]byte, 8)), errKVS1Length},
		"trailing":        {append(bytes.Clone(good), 0), errKVS1Trailing},
		"bad-magic":       {append([]byte{0, 'K', 'V', 'S', '2'}, good[5:]...), errKVS1Magic},
		"empty-input":     {nil, errKVS1Short},
	}
	for name, tc := range cases {
		if m, err := kvs1Decode(tc.data); !errors.Is(err, tc.want) || m != nil {
			t.Fatalf("%s: %v, %v; want %v", name, m, err, tc.want)
		}
	}
	if m, err := kvs1Decode(slices.Concat(header(2), pair("", "x"), pair("a", ""))); err != nil || m[""] != "x" {
		t.Fatalf("empty key/value rejected: %v", err)
	}
}

// testKVS1CrossReject: прежний gob-reader отвергает KVS1, KVS1 — gob.
func testKVS1CrossReject(t *testing.T) {
	pairs := kvPairs(3, 16, 16)
	old := NewDataStore()
	for k, v := range pairs {
		old.Put(k, v)
	}
	gobBytes, err := old.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	newBytes, err := old.snapshot1025()
	if err != nil {
		t.Fatal(err)
	}
	if err := NewDataStore().Restore(newBytes); err == nil {
		t.Fatal("gob Restore accepted KVS1")
	}
	if err := NewDataStore().restore1025(gobBytes); !errors.Is(err, errKVS1Magic) {
		t.Fatalf("KVS1 Restore on gob = %v", err)
	}
}

// testKVS1DataStore: base — действующие Snapshot/Restore; кандидат даёт
// тот же X при обоих порядках вставки, Restore заменяет map целиком.
func testKVS1DataStore(t *testing.T) {
	for _, size := range [][3]int{{0, 0, 0}, {1, 16, 16}, {1000, 32, 1024}} {
		pairs := kvPairs(size[0], size[1], size[2])
		ds := NewDataStore()
		for k, v := range pairs {
			ds.Put(k, v)
		}
		for _, variant := range []string{"base", "cand"} {
			var data []byte
			var err error
			restored := NewDataStore()
			restored.Put("stale", "x")
			if variant == "base" {
				if data, err = ds.Snapshot(); err == nil {
					err = restored.Restore(data)
				}
			} else {
				if data, err = ds.snapshot1025(); err == nil {
					err = restored.restore1025(data)
				}
			}
			if err != nil || kvCanon(restored.data) != kvCanon(pairs) {
				t.Fatalf("%v %s: X differs: %v", size, variant, err)
			}
		}
	}
	// Ошибочный Restore оставляет новую пустую map, как прежний путь.
	for _, restore := range []func(*DataStore) error{
		func(ds *DataStore) error { return ds.Restore([]byte{1, 2, 3}) },
		func(ds *DataStore) error { return ds.restore1025([]byte{1, 2, 3}) },
	} {
		ds := NewDataStore()
		ds.Put("k", "v")
		if err := restore(ds); err == nil || len(ds.data) != 0 {
			t.Fatalf("failed Restore left %d pairs, err %v", len(ds.data), err)
		}
	}
}

// testKVS1Corpus сверяет генератор K с принятым корпусом.
func testKVS1Corpus(t *testing.T) {
	path := os.Getenv("CODEC1025_CORPUS")
	if path == "" {
		t.Skip("CODEC1025_CORPUS не задан: проверка по принятому корпусу не выполняется")
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	records, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	col := map[string]int{}
	for i, name := range records[0] {
		col[name] = i
	}
	checked := 0
	done := map[string]bool{}
	for _, r := range records[1:] {
		caseID, want := r[col["case_id"]], r[col["expected_sha256"]]
		if r[col["package"]] != "./pkg/kvservice" || !strings.HasPrefix(caseID, "K-") || want == "" {
			continue
		}
		var pairs, keyLen, valueLen int
		name := strings.TrimPrefix(strings.TrimPrefix(caseID, "K-R-"), "K-")
		if strings.HasPrefix(name, "p0") {
			pairs = 0
		} else if _, err := fmt.Sscanf(name, "p%d-k%dv%d", &pairs, &keyLen, &valueLen); err != nil {
			t.Fatalf("%s: %v", caseID, err)
		}
		checked++
		size := fmt.Sprint(pairs, keyLen, valueLen)
		if done[size] {
			continue
		}
		done[size] = true
		data := kvPairs(pairs, keyLen, valueLen)
		if got := kvCanon(data); got != want {
			t.Fatalf("%s: generator X %s, corpus %s", caseID, got, want)
		}
		encoded, err := kvs1Encode(data)
		if err != nil {
			t.Fatal(err)
		}
		back, err := kvs1Decode(encoded)
		if err != nil || kvCanon(back) != want {
			t.Fatalf("%s: KVS1 round-trip differs: %v", caseID, err)
		}
		var old bytes.Buffer
		if err := gob.NewEncoder(&old).Encode(data); err != nil {
			t.Fatal(err)
		}
		oldBack := map[string]string{}
		if err := gob.NewDecoder(&old).Decode(&oldBack); err != nil || kvCanon(oldBack) != want {
			t.Fatalf("%s: gob round-trip differs: %v", caseID, err)
		}
		kvCheckBaseLength(t, caseID, data, want)
	}
	for _, r := range records[1:] {
		if strings.HasPrefix(r[col["case_id"]], "K-golden-") {
			want := r[col["expected_hex"]]
			cand := map[string]map[string]string{"K-golden-empty": {}, "K-golden-a-b": {"a": "b"}}[r[col["case_id"]]]
			got, err := kvs1Encode(cand)
			if err != nil || hex.EncodeToString(got) != want {
				t.Fatalf("%s: %x != %s", r[col["case_id"]], got, want)
			}
		}
	}
	t.Logf("checked %d K rows over %d distinct sizes", checked, len(done))
}

// kvCheckBaseLength — факт 2 раунда 9: у base gob-map сравниваются
// encoded length и X, а не hash bytes. Длина должна быть одной и той же
// для нескольких вызовов production Snapshot при обоих порядках вставки;
// bytes KVS1 при этом совпадают точно.
func kvCheckBaseLength(t *testing.T, caseID string, data map[string]string, want string) {
	t.Helper()
	keys := slices.Sorted(maps.Keys(data))
	asc, desc := NewDataStore(), NewDataStore()
	for _, k := range keys {
		asc.Put(k, data[k])
	}
	for i := len(keys) - 1; i >= 0; i-- {
		desc.Put(keys[i], data[keys[i]])
	}
	length, hashes := -1, map[[32]byte]bool{}
	for _, ds := range []*DataStore{asc, desc} {
		for range 3 {
			got, err := ds.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
			if length >= 0 && len(got) != length {
				t.Fatalf("%s: gob length %d != %d", caseID, len(got), length)
			}
			length = len(got)
			hashes[sha256.Sum256(got)] = true
			back := NewDataStore()
			if err := back.Restore(got); err != nil || kvCanon(back.data) != want {
				t.Fatalf("%s: base X differs: %v", caseID, err)
			}
		}
	}
	a, errA := asc.snapshot1025()
	d, errD := desc.snapshot1025()
	if errA != nil || errD != nil || !bytes.Equal(a, d) {
		t.Fatalf("%s: KVS1 bytes depend on insertion order: %v %v", caseID, errA, errD)
	}
	t.Logf("%s: base gob length %d stable over 6 calls, distinct gob hashes %d; KVS1 length %d canonical",
		caseID, length, len(hashes), len(a))
}
