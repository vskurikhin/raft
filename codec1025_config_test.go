package raft

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"reflect"
	"strings"
	"testing"
)

// c1025MustHex разбирает эталон, записанный вручную по таблице формата.
func c1025MustHex(t *testing.T, s string) []byte {
	t.Helper()
	data, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// c1025CanonConfig — ожидаемое X по составу пакета.
func c1025CanonConfig(cfg Configuration) string {
	servers := make([]c1025Server, 0, len(cfg.ConfigServers))
	for _, s := range cfg.ConfigServers {
		servers = append(servers, c1025Server{ID: int(s.ID), Suffrage: int(s.Suffrage), Address: string(s.Address)})
	}
	return c1025CanonX(servers)
}

// cfc1Golden — независимые векторы формата; hex выписан вручную.
var cfc1Golden = []struct {
	name string
	cfg  Configuration
	hex  string
}{
	{"empty", Configuration{}, "0043464331 0000000000000000"},
	{"one-a", Configuration{ConfigServers: []ConfigServer{{ID: 1, Suffrage: Voter, Address: "a"}}},
		"0043464331 0000000000000001 0000000000000001 0000000000000001 0000000000000001 61"},
	{"negID", Configuration{ConfigServers: []ConfigServer{{ID: -1, Suffrage: Voter, Address: "a"}}},
		"0043464331 0000000000000001 ffffffffffffffff 0000000000000001 0000000000000001 61"},
	{"intedge", Configuration{ConfigServers: []ConfigServer{
		{ID: math.MinInt64, Suffrage: Voter, Address: "a"},
		{ID: math.MaxInt64, Suffrage: Voter, Address: "a"},
	}},
		"0043464331 0000000000000002 8000000000000000 0000000000000001 0000000000000001 61" +
			" 7fffffffffffffff 0000000000000001 0000000000000001 61"},
	{"suffrage-unknown", Configuration{ConfigServers: []ConfigServer{
		{ID: 1, Suffrage: Voter, Address: "a"}, {ID: 2, Suffrage: 3, Address: "b"},
	}},
		"0043464331 0000000000000002 0000000000000001 0000000000000001 0000000000000001 61" +
			" 0000000000000002 0000000000000003 0000000000000001 62"},
}

func TestCodec1025Config(t *testing.T) {
	t.Run("golden", testCFC1Golden)
	t.Run("nil-vs-empty", testCFC1NilVsEmpty)
	t.Run("order", testCFC1Order)
	t.Run("semantic", testCFC1Semantic)
	t.Run("malformed", testCFC1Malformed)
	t.Run("cross-reject", testCFC1CrossReject)
	t.Run("corpus", testCFC1Corpus)
}

func testCFC1Golden(t *testing.T) {
	for _, tc := range cfc1Golden {
		want := c1025MustHex(t, tc.hex)
		got, err := cfc1Encode(tc.cfg)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s: encode = %x, %v; want %x", tc.name, got, err, want)
		}
		back, err := cfc1Decode(want)
		if err != nil || !reflect.DeepEqual(back, tc.cfg) {
			t.Fatalf("%s: decode = %+v, %v; want %+v", tc.name, back, err, tc.cfg)
		}
	}
}

func testCFC1NilVsEmpty(t *testing.T) {
	empty := c1025MustHex(t, cfc1Golden[0].hex)
	for _, cfg := range []Configuration{{}, {ConfigServers: []ConfigServer{}}} {
		got, err := cfc1Encode(cfg)
		if err != nil || !bytes.Equal(got, empty) {
			t.Fatalf("encode(%#v) = %x, %v", cfg, got, err)
		}
	}
	back, err := cfc1Decode(empty)
	if err != nil || back.ConfigServers != nil {
		t.Fatalf("decode(empty) = %#v, %v; want nil servers", back, err)
	}
	// Прежний gob тоже не различает nil и пустой срез.
	for _, cfg := range []Configuration{{}, {ConfigServers: []ConfigServer{}}} {
		data, err := EncodeConfiguration(cfg)
		if err != nil {
			t.Fatal(err)
		}
		old, err := DecodeConfiguration(data)
		if err != nil || old.ConfigServers != nil {
			t.Fatalf("gob decode = %#v, %v", old, err)
		}
	}
}

func testCFC1Order(t *testing.T) {
	servers := c1025QServers("V", 5, "D32")
	reversed := make([]c1025Server, 0, len(servers))
	for i := len(servers) - 1; i >= 0; i-- {
		reversed = append(reversed, servers[i])
	}
	perm := []int{22, 1, 4, 18, 9, 19, 17, 14, 10, 23, 5, 21, 3, 6, 15, 16, 11, 13, 20, 8, 12, 25, 24, 2, 7}
	base := c1025QServers("N", 25, "D96")
	shuffled := make([]c1025Server, 0, len(perm))
	for _, id := range perm {
		shuffled = append(shuffled, base[id-1])
	}
	for _, list := range [][]c1025Server{reversed, shuffled} {
		cfg := c1025Config(list)
		data, err := cfc1Encode(cfg)
		if err != nil {
			t.Fatal(err)
		}
		back, err := cfc1Decode(data)
		if err != nil || !reflect.DeepEqual(back, cfg) {
			t.Fatalf("order not preserved: %v", err)
		}
	}
}

func testCFC1Semantic(t *testing.T) {
	ok := c1025Config(c1025QServers("N", 3, "D32"))
	if err := cfc1ValidateSemantic(ok); err != nil {
		t.Fatalf("valid configuration rejected: %v", err)
	}
	cases := map[string]Configuration{
		"empty":            {},
		"dup-id":           {ConfigServers: []ConfigServer{{ID: 1, Address: "a", Suffrage: Voter}, {ID: 1, Address: "b", Suffrage: Voter}}},
		"dup-addr":         {ConfigServers: []ConfigServer{{ID: 1, Address: "a", Suffrage: Voter}, {ID: 2, Address: "a", Suffrage: Voter}}},
		"no-voter":         {ConfigServers: []ConfigServer{{ID: 1, Address: "a", Suffrage: Nonvoter}, {ID: 2, Address: "b", Suffrage: Nonvoter}}},
		"empty-addr":       {ConfigServers: []ConfigServer{{ID: 1, Address: "", Suffrage: Voter}}},
		"suffrage-unknown": {ConfigServers: []ConfigServer{{ID: 1, Address: "a", Suffrage: Voter}, {ID: 2, Address: "b", Suffrage: 3}}},
	}
	for name, cfg := range cases {
		// Структурный разбор сохраняет значение, отказ — только на семантике.
		data, err := cfc1Encode(cfg)
		if err != nil {
			t.Fatal(err)
		}
		back, err := cfc1Decode(data)
		if err != nil {
			t.Fatalf("%s: structural decode failed: %v", name, err)
		}
		if err := cfc1ValidateSemantic(back); !errors.Is(err, errCFC1Semantics) {
			t.Fatalf("%s: semantic validation = %v", name, err)
		}
		// Прежняя проверка состава отвергает те же случаи.
		if checkConfiguration(cfg) == nil && name != "suffrage-unknown" {
			t.Fatalf("%s: checkConfiguration accepted", name)
		}
	}
}

func cfc1Header(count uint64) []byte {
	return binary.BigEndian.AppendUint64(bytes.Clone(cfc1Magic), count)
}

func testCFC1Malformed(t *testing.T) {
	one := c1025MustHex(t, cfc1Golden[1].hex)
	q3, err := cfc1Encode(c1025Config(c1025QServers("V", 3, "D32")))
	if err != nil {
		t.Fatal(err)
	}
	for _, full := range [][]byte{one, q3} {
		for n := range len(full) {
			if cfg, err := cfc1Decode(full[:n]); err == nil || cfg.ConfigServers != nil {
				t.Fatalf("truncation at %d accepted: %+v", n, cfg)
			}
		}
	}
	server := func(length uint64) []byte {
		out := cfc1Header(1)
		out = binary.BigEndian.AppendUint64(out, 1)
		out = binary.BigEndian.AppendUint64(out, 1)
		return binary.BigEndian.AppendUint64(out, length)
	}
	cases := map[string]struct {
		data []byte
		want error
	}{
		"empty-input":         {nil, errCFC1Empty},
		"bad-magic":           {append([]byte{0x00, 'C', 'F', 'X', '1'}, make([]byte, 8)...), errCFC1Magic},
		"unknown-version":     {append([]byte{0x00, 'C', 'F', 'C', '2'}, make([]byte, 8)...), errCFC1Version},
		"trailing":            {append(bytes.Clone(one), 0), errCFC1Trailing},
		"count-beyond":        {append(cfc1Header(2), one[13:]...), errCFC1Count},
		"count-MaxUint64":     {cfc1Header(math.MaxUint64), errCFC1Count},
		"count-sum-overflow":  {append(cfc1Header(math.MaxUint64/cfc1MinServerSize+1), make([]byte, 48)...), errCFC1Count},
		"len-MaxUint64":       {server(math.MaxUint64), errCFC1Length},
		"len-MaxInt+1":        {server(uint64(math.MaxInt) + 1), errCFC1Length},
		"len-MaxInt-1":        {server(uint64(math.MaxInt) - 1), errCFC1Length},
		"len-beyond-by-one":   {append(server(2), 'a'), errCFC1Length},
		"gob-zero-length-msg": {[]byte{0x00}, errCFC1Short},
	}
	for name, tc := range cases {
		cfg, err := cfc1Decode(tc.data)
		if !errors.Is(err, tc.want) || cfg.ConfigServers != nil {
			t.Fatalf("%s: decode = %+v, %v; want %v", name, cfg, err, tc.want)
		}
	}
	// Нулевая длина адреса допустима структурно.
	if cfg, err := cfc1Decode(server(0)); err != nil || len(cfg.ConfigServers) != 1 || cfg.ConfigServers[0].Address != "" {
		t.Fatalf("len0 = %+v, %v", cfg, err)
	}
}

// testCFC1CrossReject: префикс 00 не может начинать сообщение gob, поэтому
// прежний разборщик отвергает CFC1, а CFC1 отвергает gob без запасного пути.
func testCFC1CrossReject(t *testing.T) {
	cfg := c1025Config(c1025QServers("V", 3, "D32"))
	newBytes, err := cfc1Encode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeConfiguration(newBytes); err == nil {
		t.Fatal("gob reader accepted CFC1 bytes")
	}
	oldBytes, err := EncodeConfiguration(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cfc1Decode(oldBytes); !errors.Is(err, errCFC1Magic) {
		t.Fatalf("CFC1 reader on gob bytes = %v", err)
	}
	if _, err := DecodeConfiguration(nil); err == nil {
		t.Fatal("gob reader accepted empty input")
	}
}

// testCFC1Corpus сверяет генератор с принятым корпусом и проверяет обе
// схемы на каждом составе Q: base — сама публичная функция gob.
func testCFC1Corpus(t *testing.T) {
	rows := c1025Rows(c1025LoadCorpus(t), ".", "TestCodec1025Config")
	checked := 0
	for _, row := range rows {
		if !strings.HasPrefix(row.CaseID, "Q-") {
			continue
		}
		servers, err := c1025ParseQ(row.CaseID)
		if err != nil {
			t.Fatal(err)
		}
		if got := c1025CanonX(servers); got != row.ExpectedSHA {
			t.Fatalf("%s %s: generator X = %s, corpus %s", row.ID, row.CaseID, got, row.ExpectedSHA)
		}
		cfg := c1025Config(servers)
		data, err := cfc1Encode(cfg)
		if err != nil {
			t.Fatal(err)
		}
		back, err := cfc1Decode(data)
		if err != nil || c1025CanonConfig(back) != row.ExpectedSHA || cfc1ValidateSemantic(back) != nil {
			t.Fatalf("%s: CFC1 round-trip X differs: %v", row.CaseID, err)
		}
		old, err := EncodeConfiguration(cfg)
		if err != nil {
			t.Fatal(err)
		}
		oldBack, err := DecodeConfiguration(old)
		if err != nil || c1025CanonConfig(oldBack) != row.ExpectedSHA {
			t.Fatalf("%s: gob round-trip X differs: %v", row.CaseID, err)
		}
		checked++
	}
	for _, row := range rows {
		if row.ExpectedHex == "" {
			continue
		}
		found := false
		for _, g := range cfc1Golden {
			got, err := cfc1Encode(g.cfg)
			if err == nil && hex.EncodeToString(got) == row.ExpectedHex {
				found = true
			}
		}
		if !found {
			t.Fatalf("%s %s: corpus golden %s not produced by any table vector", row.ID, row.CaseID, row.ExpectedHex)
		}
	}
	t.Logf("checked %d Q rows of %d assigned rows", checked, len(rows))
}

// c1025LegacyScalar — оракул: прежний gob-декодер в int. strict — политика
// импорта (ровно одно значение), иначе — первое значение при старте.
func c1025LegacyScalar(data []byte, strict bool) (int, error) {
	var v int
	d := gob.NewDecoder(bytes.NewReader(data))
	if err := d.Decode(&v); err != nil {
		return 0, err
	}
	if strict {
		var extra any
		if err := d.Decode(&extra); !errors.Is(err, io.EOF) {
			return 0, errors.New("trailing data")
		}
	}
	return v, nil
}

func c1025GobBytes(t *testing.T, v any) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(v); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

var c1025ScalarValues = []int{
	math.MinInt64, math.MinInt32 - 1, math.MinInt32, -129, -128, -65, -64, -1,
	0, 1, 63, 64, 127, 128, 255, 256, math.MaxInt32, math.MaxInt32 + 1, math.MaxInt64,
}

func TestCodec1025Scalar(t *testing.T) {
	t.Run("golden", testGSI1Golden)
	t.Run("gob-bytes", testGSI1GobBytes)
	t.Run("legacy", testGSI1Legacy)
	t.Run("overflow32", testGSI1Overflow32)
	t.Run("cache-path", testGSI1CachePath)
	t.Run("corpus", testGSI1Corpus)
}

func testGSI1Golden(t *testing.T) {
	golden := map[int]string{
		0: "03040000", -1: "03040001", 1: "03040002", 64: "040400ff80", -64: "0304007f",
		63: "0304007e", 127: "040400fffe", 128: "050400fe0100",
		math.MaxInt32: "070400fcfffffffe", math.MaxInt64: "0b0400f8fffffffffffffffe",
	}
	for v, want := range golden {
		if got := hex.EncodeToString(gsi1Encode(v)); got != want {
			t.Fatalf("gsi1Encode(%d) = %s, want %s", v, got, want)
		}
		back, err := gsi1DecodeScalar(c1025MustHex(t, want), true)
		if err != nil || back != v {
			t.Fatalf("decode(%s) = %d, %v", want, back, err)
		}
	}
}

// testGSI1GobBytes: публичные bytes Get/Set прежние — кодер совпадает со
// стандартным gob на всех границах int.
func testGSI1GobBytes(t *testing.T) {
	for _, v := range c1025ScalarValues {
		want := c1025GobBytes(t, v)
		if got := gsi1Encode(v); !bytes.Equal(got, want) {
			t.Fatalf("gsi1Encode(%d) = %x, gob %x", v, got, want)
		}
		got, err := gsi1DecodeScalar(want, true)
		if err != nil || got != v {
			t.Fatalf("decode(gob %d) = %d, %v", v, got, err)
		}
	}
}

// c1025ScalarLegacyCorpus — потоки, которые сравниваются с прежним
// декодером в обеих политиках EOF.
func c1025ScalarLegacyCorpus(t *testing.T) map[string][]byte {
	t.Helper()
	defs := c1025GobDefinitions(t)
	structValue := c1025GobBytes(t, struct{ X int }{1})
	corpus := map[string][]byte{
		"canonical-delta0":    c1025MustHex(t, "03040000"),
		"noncanonical-delta0": c1025MustHex(t, "0404ff0000"),
		"noncanonical-8B":     c1025MustHex(t, "0b04f8000000000000000000"),
		"delta-nonzero":       c1025MustHex(t, "03040100"),
		"marker-ff":           c1025MustHex(t, "0304ff00"),
		"inner-tail":          c1025MustHex(t, "0404000201"),
		"outer-tail":          append(gsi1Encode(1), gsi1Encode(2)...),
		"framing-trunc-len":   c1025MustHex(t, "05040000"),
		"framing-trunc-uint":  c1025MustHex(t, "fe"),
		"framing-zero":        {0x00},
		"value-trunc":         c1025MustHex(t, "030400fe"),
		"overflow64":          c1025MustHex(t, "0c0400f7000000000000000001"),
		"defs-only-eof":       defs,
		"dup-def":             append(bytes.Clone(defs), defs...),
		"nonint-struct":       structValue,
		"nonint-uint":         c1025GobBytes(t, uint(1)),
		"nonint-string":       c1025GobBytes(t, "x"),
		"typeid-0":            c1025MustHex(t, "03000000"),
		"typeid-pos-ne2":      c1025MustHex(t, "03060000"),
		"thirdparty-int64":    c1025GobBytes(t, int64(-5)),
		"thirdparty-int8":     c1025GobBytes(t, int8(7)),
		"empty":               nil,
	}
	var iface any = 3
	corpus["nonint-interface"] = c1025GobBytes(t, &iface)
	for _, v := range []int{0, -1, 1, math.MaxInt} {
		corpus["defs-int-"+hex.EncodeToString(gsi1Encode(v))] = append(bytes.Clone(defs), gsi1Encode(v)...)
	}
	return corpus
}

// c1025GobDefinitions возвращает только сообщения определений типов из
// gob Encode(struct{X int}{1}), без сообщения значения.
func c1025GobDefinitions(t *testing.T) []byte {
	t.Helper()
	stream := c1025GobBytes(t, struct{ X int }{1})
	var defs []byte
	for rest := stream; len(rest) > 0; {
		message, next, err := gsi1Frame(rest)
		if err != nil {
			t.Fatal(err)
		}
		id, _, ok := gsi1ReadUint(message)
		if !ok {
			t.Fatal("bad type id")
		}
		if gsi1Signed(id) < 0 {
			defs = append(defs, rest[:len(rest)-len(next)]...)
		}
		rest = next
	}
	if len(defs) == 0 {
		t.Fatal("no definition messages")
	}
	return defs
}

func testGSI1Legacy(t *testing.T) {
	for name, data := range c1025ScalarLegacyCorpus(t) {
		for _, strict := range []bool{false, true} {
			want, wantErr := c1025LegacyScalar(data, strict)
			got, gotErr := gsi1DecodeScalar(data, strict)
			if (wantErr == nil) != (gotErr == nil) || got != want {
				t.Errorf("%s strict=%v: gsi1 = %d, %v; legacy = %d, %v", name, strict, got, gotErr, want, wantErr)
			}
		}
	}
}

func testGSI1Overflow32(t *testing.T) {
	for _, v := range []int{math.MaxInt32 + 1, math.MinInt32 - 1} {
		if _, err := gsi1DecodeScalarBits(gsi1Encode(v), true, 32); !errors.Is(err, errGSI1Range) {
			t.Fatalf("value %d on 32-bit = %v", v, err)
		}
	}
	for _, v := range []int{math.MaxInt32, math.MinInt32} {
		if got, err := gsi1DecodeScalarBits(gsi1Encode(v), true, 32); err != nil || got != v {
			t.Fatalf("value %d on 32-bit = %d, %v", v, got, err)
		}
	}
}

// testGSI1CachePath: кэш CM хранит bytes; промах и попадание дают те же
// bytes, что и кандидат, при прежнем жизненном цикле записи кэша.
func testGSI1CachePath(t *testing.T) {
	for _, v := range c1025ScalarValues {
		var entry scalarCacheEntry
		miss := bytes.Clone(encodeScalarLocked(&entry, v))
		hit := encodeScalarLocked(&entry, v)
		cand := gsi1Encode(v)
		if !bytes.Equal(miss, cand) || !bytes.Equal(hit, cand) {
			t.Fatalf("value %d: miss %x hit %x cand %x", v, miss, hit, cand)
		}
	}
}

func testGSI1Corpus(t *testing.T) {
	rows := c1025Rows(c1025LoadCorpus(t), ".", "TestCodec1025Scalar")
	checked := 0
	for _, row := range rows {
		if row.ExpectedHex == "" {
			continue
		}
		want := c1025MustHex(t, row.ExpectedHex)
		v, err := c1025LegacyScalar(want, true)
		if err != nil {
			t.Fatalf("%s: corpus bytes rejected by legacy decoder: %v", row.CaseID, err)
		}
		if got := gsi1Encode(v); !bytes.Equal(got, want) {
			t.Fatalf("%s: gsi1Encode(%d) = %x, corpus %x", row.CaseID, v, got, want)
		}
		checked++
	}
	t.Logf("checked %d golden rows of %d assigned rows", checked, len(rows))
}
