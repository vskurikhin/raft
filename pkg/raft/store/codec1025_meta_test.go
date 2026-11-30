package store

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

const smd1MinSize = 65

var smd1Magic = []byte{0x00, 'S', 'M', 'D', '1'}

var (
	errSMD1Short    = errors.New("smd1: truncated metadata")
	errSMD1Magic    = errors.New("smd1: bad magic")
	errSMD1Version  = errors.New("smd1: unknown metadata version")
	errSMD1Length   = errors.New("smd1: length exceeds input")
	errSMD1Range    = errors.New("smd1: value exceeds platform int")
	errSMD1Trailing = errors.New("smd1: trailing data")
	errSMD1Field    = errors.New("smd1: invalid metadata field")
)

// smd1Encode пишет метаданные снимка: вложенный состав всегда CFC1,
// CRC тела — ровно 4 bytes.
func smd1Encode(meta *fileSnapshotMeta) ([]byte, error) {
	if len(meta.CRC) != 4 {
		return nil, fmt.Errorf("%w: CRC length %d", errSMD1Field, len(meta.CRC))
	}
	config, err := cfc1Encode(meta.Configuration)
	if err != nil {
		return nil, err
	}
	if len(meta.ID) > math.MaxInt-smd1MinSize-len(config) {
		return nil, errCFC1Oversize
	}
	out := make([]byte, 0, smd1MinSize+len(meta.ID)+len(config))
	out = append(out, smd1Magic...)
	out = binary.BigEndian.AppendUint64(out, uint64(int64(meta.Version)))
	out = binary.BigEndian.AppendUint64(out, uint64(len(meta.ID)))
	out = append(out, meta.ID...)
	for _, v := range []int64{int64(meta.Index), int64(meta.Term), int64(meta.ConfigIndex), meta.Size} {
		out = binary.BigEndian.AppendUint64(out, uint64(v))
	}
	out = binary.BigEndian.AppendUint64(out, uint64(len(config)))
	out = append(out, config...)
	return append(out, meta.CRC...), nil
}

// smd1Decode — строгий разбор одной metadata: хвост, ID каталога, Version,
// Size≥0, длина CRC. Частичный результат не возвращается.
func smd1Decode(data []byte, id string) (*fileSnapshotMeta, error) {
	if len(data) < len(smd1Magic) {
		return nil, errSMD1Short
	}
	if !bytes.Equal(data[:4], smd1Magic[:4]) {
		return nil, errSMD1Magic
	}
	if data[4] != smd1Magic[4] {
		return nil, errSMD1Version
	}
	if len(data) < smd1MinSize {
		return nil, errSMD1Short
	}
	r := smd1Reader{data: data[len(smd1Magic):]}
	var meta fileSnapshotMeta
	meta.Version = r.int()
	idLength := r.uint()
	if r.err == nil && idLength > uint64(len(r.data)) {
		return nil, errSMD1Length
	}
	meta.ID = string(r.take(idLength))
	meta.Index, meta.Term, meta.ConfigIndex = r.int(), r.int(), r.int()
	meta.Size = int64(r.uint())
	configLength := r.uint()
	if r.err == nil && configLength > uint64(len(r.data)) {
		return nil, errSMD1Length
	}
	config := r.take(configLength)
	crc := r.take(4)
	if r.err != nil {
		return nil, r.err
	}
	if len(r.data) != 0 {
		return nil, errSMD1Trailing
	}
	cfg, err := cfc1Decode(config)
	if err != nil {
		return nil, err
	}
	meta.Configuration = cfg
	meta.CRC = bytes.Clone(crc)
	if meta.ID != id || meta.Version != contract.ProtocolVersion || meta.Size < 0 {
		return nil, fmt.Errorf("%w: ID/Version/Size", errSMD1Field)
	}
	return &meta, nil
}

// smd1Reader последовательно читает поля и запоминает первую ошибку.
type smd1Reader struct {
	data []byte
	err  error
}

func (r *smd1Reader) uint() uint64 {
	if r.err != nil {
		return 0
	}
	if len(r.data) < 8 {
		r.err = errSMD1Short
		return 0
	}
	v := binary.BigEndian.Uint64(r.data[:8])
	r.data = r.data[8:]
	return v
}

func (r *smd1Reader) int() int {
	v, ok := c1025IntFromInt64(int64(r.uint()), 64)
	if !ok && r.err == nil {
		r.err = errSMD1Range
	}
	return v
}

func (r *smd1Reader) take(n uint64) []byte {
	if r.err != nil {
		return nil
	}
	if n > uint64(len(r.data)) {
		r.err = errSMD1Short
		return nil
	}
	out := r.data[:int(n)]
	r.data = r.data[int(n):]
	return out
}

// metaBuild — выбранное представление metadata: gob (M=NO_GO) или SMD1.
type metaBuild int

const (
	metaBuildGob metaBuild = iota
	metaBuildSMD1
)

// encodeMeta1025 — содержимое meta.dat, как его пишет writeMeta.
func encodeMeta1025(build metaBuild, meta *fileSnapshotMeta) ([]byte, error) {
	if build == metaBuildSMD1 {
		return smd1Encode(meta)
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(meta); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// readMeta1025 — копия FileSnapshot.readMeta; отличие только в разборщике.
func readMeta1025(f *FileSnapshot, build metaBuild, id string) (*fileSnapshotMeta, error) {
	fh, err := f.ops.open(filepath.Join(f.path, id, _metaFileName))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, &snapshotMissingMetaError{err}
		}
		return nil, err
	}
	data, readErr := io.ReadAll(fh)
	var meta *fileSnapshotMeta
	var decodeErr error
	if build == metaBuildSMD1 {
		meta, decodeErr = smd1Decode(data, id)
	} else {
		meta = new(fileSnapshotMeta)
		decodeErr = gob.NewDecoder(bytes.NewReader(data)).Decode(meta)
	}
	closeErr := f.ops.closeFile(fh)
	if readErr != nil || closeErr != nil {
		return nil, errors.Join(readErr, decodeErr, closeErr)
	}
	if decodeErr != nil {
		return nil, &snapshotCorruptMetaError{decodeErr}
	}
	if meta.ID != id {
		return nil, &snapshotCorruptMetaError{errors.New("raft: snapshot metadata ID mismatch")}
	}
	return meta, nil
}

// openMeta1025 — копия проверки тела из FileSnapshot.Open поверх readMeta1025.
func openMeta1025(f *FileSnapshot, build metaBuild, id string) (*contract.SnapshotMeta, []byte, error) {
	meta, err := readMeta1025(f, build, id)
	if err != nil {
		return nil, nil, err
	}
	body, err := os.ReadFile(filepath.Join(f.path, id, _stateFileName))
	if err != nil {
		return nil, nil, err
	}
	sum := crc32.NewIEEE()
	_, _ = sum.Write(body)
	if !bytes.Equal(meta.CRC, sum.Sum(nil)) {
		return nil, nil, errors.New("raft: snapshot CRC mismatch")
	}
	if int64(len(body)) != meta.Size {
		return nil, nil, errors.New("raft: snapshot size mismatch")
	}
	return cloneMeta(&meta.SnapshotMeta), body, nil
}

func TestCodec1025Meta(t *testing.T) {
	t.Run("golden", testSMD1Golden)
	t.Run("base-equivalence", testMetaBaseEquivalence)
	t.Run("malformed", testSMD1Malformed)
	t.Run("publish-paths", testMetaPublishPaths)
	t.Run("corpus", testMetaCorpus)
}

func smd1GoldenMeta() *fileSnapshotMeta {
	return &fileSnapshotMeta{
		SnapshotMeta: contract.SnapshotMeta{
			Version: 3, ID: "s", Index: 0, Term: 1, ConfigIndex: 0, Size: 3,
			Configuration: contract.Configuration{ConfigServers: []contract.ConfigServer{{ID: 1, Address: "a", Suffrage: contract.Voter}}},
		},
		CRC: []byte{0x35, 0x24, 0x41, 0xc2},
	}
}

// smd1GoldenHex выписан вручную по таблице формата; CRC — IEEE от "abc".
const smd1GoldenHex = "00534d4431" + "0000000000000003" + "0000000000000001" + "73" +
	"0000000000000000" + "0000000000000001" + "0000000000000000" + "0000000000000003" +
	"0000000000000026" +
	"0043464331" + "0000000000000001" + "0000000000000001" + "0000000000000001" + "0000000000000001" + "61" +
	"352441c2"

func testSMD1Golden(t *testing.T) {
	sum := crc32.ChecksumIEEE([]byte("abc"))
	if got := fmt.Sprintf("%08x", sum); got != "352441c2" {
		t.Fatalf("CRC(abc) = %s", got)
	}
	want := c1025MustHexStore(t, smd1GoldenHex)
	got, err := smd1Encode(smd1GoldenMeta())
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("encode = %x, %v; want %x", got, err, want)
	}
	back, err := smd1Decode(want, "s")
	if err != nil || !reflect.DeepEqual(back, smd1GoldenMeta()) {
		t.Fatalf("decode = %+v, %v", back, err)
	}
}

// publishSnapshot1025 публикует снимок действующим приёмником.
func publishSnapshot1025(t *testing.T, dir string, cfg contract.Configuration, body []byte) (*FileSnapshot, string) {
	t.Helper()
	snaps, err := NewFileSnapshot(dir, 1)
	if err != nil {
		t.Fatal(err)
	}
	sink, err := snaps.Create(10, 2, 0, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sink.Write(body); err != nil {
		t.Fatal(err)
	}
	if err := sink.Close(); err != nil {
		t.Fatal(err)
	}
	return snaps, sink.ID()
}

// testMetaBaseEquivalence: копия gob даёт bytes meta.dat действующего
// writeMeta и тот же результат/ошибки readMeta.
func testMetaBaseEquivalence(t *testing.T) {
	for _, n := range []int{1, 3, 25, 1000} {
		cfg := c1025Config(c1025QServers("N", n, "D96"))
		snaps, id := publishSnapshot1025(t, t.TempDir(), cfg, []byte("abc"))
		raw, err := os.ReadFile(filepath.Join(snaps.path, id, _metaFileName))
		if err != nil {
			t.Fatal(err)
		}
		prod, prodErr := snaps.readMeta(id)
		copyMeta, copyErr := readMeta1025(snaps, metaBuildGob, id)
		if prodErr != nil || copyErr != nil || !reflect.DeepEqual(prod, copyMeta) {
			t.Fatalf("n=%d: readMeta differs: %v / %v", n, prodErr, copyErr)
		}
		encoded, err := encodeMeta1025(metaBuildGob, prod)
		if err != nil || !bytes.Equal(encoded, raw) {
			t.Fatalf("n=%d: gob copy bytes differ from writeMeta", n)
		}
		for name, data := range map[string][]byte{"trunc": raw[:len(raw)/2], "garbage": {1, 2, 3}, "smd1": mustSMD1(t, prod)} {
			if err := os.WriteFile(filepath.Join(snaps.path, id, _metaFileName), data, 0o600); err != nil {
				t.Fatal(err)
			}
			_, prodErr := snaps.readMeta(id)
			_, copyErr := readMeta1025(snaps, metaBuildGob, id)
			if fmt.Sprint(prodErr) != fmt.Sprint(copyErr) || prodErr == nil {
				t.Fatalf("n=%d %s: errors differ: %v / %v", n, name, prodErr, copyErr)
			}
		}
	}
}

func mustSMD1(t *testing.T, meta *fileSnapshotMeta) []byte {
	t.Helper()
	data, err := smd1Encode(meta)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func c1025MustHexStore(t *testing.T, s string) []byte {
	t.Helper()
	out, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func testSMD1Malformed(t *testing.T) {
	good := c1025MustHexStore(t, smd1GoldenHex)
	for n := range len(good) {
		if meta, err := smd1Decode(good[:n], "s"); err == nil || meta != nil {
			t.Fatalf("truncation at %d accepted", n)
		}
	}
	mutate := func(f func(m *fileSnapshotMeta)) []byte {
		m := smd1GoldenMeta()
		f(m)
		out := c1025SMD1Raw(m)
		return out
	}
	cases := map[string]struct {
		data []byte
		id   string
	}{
		"trailing":        {append(bytes.Clone(good), 0), "s"},
		"bad-magic":       {append([]byte{0, 'S', 'M', 'X', '1'}, good[5:]...), "s"},
		"unknown-version": {append([]byte{0, 'S', 'M', 'D', '2'}, good[5:]...), "s"},
		"ID-mismatch-dir": {good, "t"},
		"Size-negative":   {mutate(func(m *fileSnapshotMeta) { m.Size = -1 }), "s"},
		"meta-Version-2":  {mutate(func(m *fileSnapshotMeta) { m.Version = 2 }), "s"},
		"CRC-len-3":       {append(bytes.Clone(good[:len(good)-4]), good[len(good)-4:len(good)-1]...), "s"},
		"CRC-len-5":       {append(bytes.Clone(good), 0x00), "s"},
		"config-gob":      {c1025SMD1WithConfig(t, smd1GoldenMeta(), c1025GobConfig(t)), "s"},
		"config-tail":     {c1025SMD1WithConfig(t, smd1GoldenMeta(), append(c1025MustHexStore(t, "00434643310000000000000000"), 0)), "s"},
		"idlen-max":       {append(append(bytes.Clone(good[:13]), 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff), good[21:]...), "s"},
	}
	for name, tc := range cases {
		if meta, err := smd1Decode(tc.data, tc.id); err == nil || meta != nil {
			t.Fatalf("%s accepted: %+v", name, meta)
		}
	}
}

// c1025SMD1Raw кодирует без проверок кодировщика, чтобы получить
// недопустимые значения полей.
func c1025SMD1Raw(m *fileSnapshotMeta) []byte {
	config, _ := cfc1Encode(m.Configuration)
	return c1025SMD1Assemble(m, config)
}

func c1025SMD1WithConfig(t *testing.T, m *fileSnapshotMeta, config []byte) []byte {
	t.Helper()
	return c1025SMD1Assemble(m, config)
}

func c1025SMD1Assemble(m *fileSnapshotMeta, config []byte) []byte {
	out := bytes.Clone(smd1Magic)
	out = binary.BigEndian.AppendUint64(out, uint64(int64(m.Version)))
	out = binary.BigEndian.AppendUint64(out, uint64(len(m.ID)))
	out = append(out, m.ID...)
	for _, v := range []int64{int64(m.Index), int64(m.Term), int64(m.ConfigIndex), m.Size} {
		out = binary.BigEndian.AppendUint64(out, uint64(v))
	}
	out = binary.BigEndian.AppendUint64(out, uint64(len(config)))
	out = append(out, config...)
	return append(out, m.CRC...)
}

func c1025GobConfig(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(smd1GoldenMeta().Configuration); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// testMetaPublishPaths: снимок, опубликованный действующим приёмником,
// после замены meta.dat на SMD1 читается кандидатом с прежней проверкой
// тела; отказы CRC/Size и смешение представлений обнаруживаются.
func testMetaPublishPaths(t *testing.T) {
	for _, size := range []int{3, 65536} {
		body := bytes.Repeat([]byte{'x'}, size)
		cfg := c1025Config(c1025QServers("V", 3, "D32"))
		snaps, id := publishSnapshot1025(t, t.TempDir(), cfg, body)
		prod, err := snaps.readMeta(id)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(snaps.path, id, _metaFileName)
		if err := os.WriteFile(path, mustSMD1(t, prod), 0o600); err != nil {
			t.Fatal(err)
		}
		meta, got, err := openMeta1025(snaps, metaBuildSMD1, id)
		if err != nil || !bytes.Equal(got, body) || !reflect.DeepEqual(meta, cloneMeta(&prod.SnapshotMeta)) {
			t.Fatalf("size %d: SMD1 open = %v", size, err)
		}
		if _, _, err := openMeta1025(snaps, metaBuildGob, id); err == nil {
			t.Fatal("gob reader accepted SMD1 metadata")
		}
		for name, change := range map[string]func(m *fileSnapshotMeta){
			"CRC-mismatch":  func(m *fileSnapshotMeta) { m.CRC = []byte{0, 0, 0, 0} },
			"Size-mismatch": func(m *fileSnapshotMeta) { m.Size++ },
		} {
			bad := *prod
			change(&bad)
			if err := os.WriteFile(path, mustSMD1(t, &bad), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, _, err := openMeta1025(snaps, metaBuildSMD1, id); err == nil {
				t.Fatalf("size %d %s accepted", size, name)
			}
		}
	}
}

// testMetaCorpus: каждый состав Q проходит SMD1 с тем же X.
func testMetaCorpus(t *testing.T) {
	rows := c1025Rows(c1025LoadCorpus(t), "./pkg/raft/store", "TestCodec1025Meta")
	checked := 0
	for _, row := range rows {
		if !strings.HasPrefix(row.CaseID, "Q-") {
			if row.CaseID == "M-golden-s" && !strings.Contains(row.ExpectedHex, "352441c2") {
				t.Fatalf("M-golden-s CRC differs: %s", row.ExpectedHex)
			}
			continue
		}
		servers, err := c1025ParseQ(row.CaseID)
		if err != nil || c1025CanonX(servers) != row.ExpectedSHA {
			t.Fatalf("%s: generator X differs from corpus (%v)", row.CaseID, err)
		}
		meta := smd1GoldenMeta()
		meta.Configuration = c1025Config(servers)
		back, err := smd1Decode(mustSMD1(t, meta), "s")
		if err != nil || c1025CanonConfigStore(back.Configuration) != row.ExpectedSHA {
			t.Fatalf("%s: SMD1 X differs: %v", row.CaseID, err)
		}
		checked++
	}
	t.Logf("checked %d Q rows of %d assigned rows", checked, len(rows))
}
