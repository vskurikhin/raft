package store

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

// walBuild — выбранное представление поля R итоговой сборки WAL v4.
// gob-R соответствует действующему коду и сборке W=NO_GO, CFC1-R — W=GO.
type walBuild int

const (
	walBuildGob walBuild = iota
	walBuildCFC1
)

func (b walBuild) String() string {
	if b == walBuildCFC1 {
		return "CFC1-R"
	}
	return "gob-R"
}

// encodeWALConfig1025 кодирует состав поля R выбранным представлением.
func encodeWALConfig1025(build walBuild, cfg contract.Configuration) ([]byte, error) {
	if build == walBuildCFC1 {
		return cfc1Encode(cfg)
	}
	var config bytes.Buffer
	if err := gob.NewEncoder(&config).Encode(cfg); err != nil {
		return nil, err
	}
	return config.Bytes(), nil
}

// decodeWALConfig1025 читает ограниченное поле R: gob-R — ровно одно
// сообщение и EOF, CFC1-R — точный префикс, полный объект без хвоста.
// Ошибка не переключает разборщик.
func decodeWALConfig1025(build walBuild, data []byte) (contract.Configuration, error) {
	if build == walBuildCFC1 {
		cfg, err := cfc1Decode(data)
		if err != nil {
			return contract.Configuration{}, fmt.Errorf("%w: configuration: %w", errLogCorrupt, err)
		}
		return cfg, nil
	}
	var cfg contract.Configuration
	decoder := gob.NewDecoder(bytes.NewReader(data))
	if err := decoder.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("%w: configuration: %w", errLogCorrupt, err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return cfg, fmt.Errorf("%w: trailing configuration data", errLogCorrupt)
	}
	return cfg, nil
}

// encodeAtomicPacket1025 — копия encodeAtomicPacket; отличие только
// в кодировании поля R.
//
//nolint:gocritic // Копия значения, как у исходной функции.
func encodeAtomicPacket1025(build walBuild, kind byte, state contract.PersistentState, entries []encodedLogEntry) ([]byte, error) {
	var config []byte
	if state.SnapshotID != "" {
		var err error
		if config, err = encodeWALConfig1025(build, state.SnapshotConfiguration); err != nil {
			return nil, err
		}
	}
	return atomicPacketWithConfig1025(kind, state, entries, config)
}

// atomicPacketWithConfig1025 собирает пакет с готовыми bytes поля R; нужен
// и для повреждённого R при верной внешней CRC.
//
//nolint:gocritic // Копия значения, как у исходной функции.
func atomicPacketWithConfig1025(kind byte, state contract.PersistentState, entries []encodedLogEntry, config []byte) ([]byte, error) {
	if uint64(len(state.SnapshotID)) > math.MaxUint32 {
		return nil, fmt.Errorf("snapshot ID too long")
	}
	body := new(bytes.Buffer)
	fields := []int{state.CurrentTerm, state.VotedFor, state.LastSnapshotIndex, state.LastSnapshotTerm}
	for _, value := range fields {
		if err := binary.Write(body, binary.BigEndian, int64(value)); err != nil {
			return nil, err
		}
	}
	if err := binary.Write(body, binary.BigEndian, uint32(len(state.SnapshotID))); err != nil {
		return nil, err
	}
	if _, err := body.WriteString(state.SnapshotID); err != nil {
		return nil, err
	}
	if err := binary.Write(body, binary.BigEndian, int64(state.SnapshotConfigIndex)); err != nil {
		return nil, err
	}
	if err := binary.Write(body, binary.BigEndian, uint64(len(config))); err != nil {
		return nil, err
	}
	if _, err := body.Write(config); err != nil {
		return nil, err
	}
	if _, err := body.Write(encodeLogBodyEncoded(entries)); err != nil {
		return nil, err
	}
	header := encodeLogBatchHeader(uint64(body.Len()), uint64(len(entries)))
	copy(header[:4], "RLB4")
	header[4] = kind
	sum := crc32.Checksum(header[:24], _crc32c)
	sum = crc32.Update(sum, _crc32c, header[28:])
	binary.BigEndian.PutUint32(header[24:28], sum)
	footer := encodeLogFooter(header[:], body.Bytes())
	copy(footer[4:], "RLCMIT4\x00")
	packet := append(header[:], body.Bytes()...)
	return append(packet, footer[:]...), nil
}

// decodeAtomicBody1025 — копия decodeAtomicBody; отличие только в чтении R.
func decodeAtomicBody1025(build walBuild, body []byte, count uint64) (contract.PersistentState, []encodedLogEntry, error) {
	var state contract.PersistentState
	if len(body) < 52 {
		return state, nil, fmt.Errorf("%w: short atomic state", errLogCorrupt)
	}
	fields := []*int{&state.CurrentTerm, &state.VotedFor, &state.LastSnapshotIndex, &state.LastSnapshotTerm}
	for i, field := range fields {
		value := int64(binary.BigEndian.Uint64(body[i*8:]))
		if value < int64(math.MinInt) || value > int64(math.MaxInt) {
			return state, nil, fmt.Errorf("%w: scalar exceeds platform range", errLogCorrupt)
		}
		*field = int(value)
	}
	idLength := uint64(binary.BigEndian.Uint32(body[32:36]))
	body = body[36:]
	if idLength > uint64(len(body)-16) {
		return state, nil, fmt.Errorf("%w: snapshot ID length", errLogCorrupt)
	}
	state.SnapshotID = string(body[:int(idLength)])
	body = body[int(idLength):]
	index := int64(binary.BigEndian.Uint64(body[:8]))
	configLength := binary.BigEndian.Uint64(body[8:16])
	body = body[16:]
	if index < int64(math.MinInt) || index > int64(math.MaxInt) || configLength > uint64(len(body)) {
		return state, nil, fmt.Errorf("%w: snapshot configuration length/index", errLogCorrupt)
	}
	state.SnapshotConfigIndex = int(index)
	if configLength > 0 {
		cfg, err := decodeWALConfig1025(build, body[:int(configLength)])
		state.SnapshotConfiguration = cfg
		if err != nil {
			return state, nil, err
		}
	} else if state.SnapshotID != "" {
		return state, nil, fmt.Errorf("%w: missing configuration", errLogCorrupt)
	}
	if state.SnapshotID == "" && configLength != 0 {
		return state, nil, fmt.Errorf("%w: unexpected configuration", errLogCorrupt)
	}
	body = body[int(configLength):]
	if count > uint64(len(body)/logEntryHeaderSize) {
		return state, nil, fmt.Errorf("%w: entry count", errLogCorrupt)
	}
	raw, err := parseLogBody(body, count)
	if err != nil {
		return state, nil, err
	}
	entries := make([]encodedLogEntry, len(raw))
	for i, entry := range raw {
		if _, err := decodeLogData(entry.typ, entry.data); err != nil {
			return state, nil, err
		}
		entries[i] = encodedLogEntry{index: entry.index, term: entry.term, typ: entry.typ, data: bytes.Clone(entry.data)}
	}
	return state, entries, nil
}

// scanAtomicFile1025 — копия scanAtomicFile с телом decodeAtomicBody1025.
func scanAtomicFile1025(build walBuild, data []byte) (atomicScan, error) {
	var scan atomicScan
	if len(data) < logFileHeaderSize {
		return scan, fmt.Errorf("%w: short atomic header", errLogCorrupt)
	}
	header := bytes.Clone(data[:logFileHeaderSize])
	if binary.BigEndian.Uint16(header[8:10]) != 4 {
		return scan, fmt.Errorf("%w: unsupported atomic version", errLogCorrupt)
	}
	want := binary.BigEndian.Uint32(header[20:])
	if crc32.Checksum(header[:20], _crc32c) != want {
		return scan, fmt.Errorf("%w: atomic header checksum", errLogCorrupt)
	}
	binary.BigEndian.PutUint16(header[8:10], logFileVersion)
	binary.BigEndian.PutUint32(header[20:], crc32.Checksum(header[:20], _crc32c))
	if err := checkLogFileHeader(header); err != nil {
		return scan, err
	}
	offset := logFileHeaderSize
	base := false
	for offset < len(data) {
		remaining := data[offset:]
		kind, body, count, total, err := readAtomicPacket(remaining)
		if errors.Is(err, io.ErrUnexpectedEOF) && base {
			scan.tail = true
			break
		}
		if err != nil {
			return atomicScan{}, err
		}
		if (!base && kind != atomicBase) || (base && kind == atomicBase) {
			return atomicScan{}, fmt.Errorf("%w: atomic packet sequence", errLogCorrupt)
		}
		state, entries, err := decodeAtomicBody1025(build, body, count)
		if err != nil {
			return atomicScan{}, err
		}
		if base {
			if err := validateStateTransition(scan.state, state); err != nil {
				return atomicScan{}, fmt.Errorf("%w: %w", errLogCorrupt, err)
			}
			if !sameSnapshot(scan.state, state) {
				return atomicScan{}, fmt.Errorf("%w: changed snapshot in incremental packet", errLogCorrupt)
			}
			entries = append(scan.entries, entries...)
		}
		if err := validateAtomicState(state, entries); err != nil {
			return atomicScan{}, fmt.Errorf("%w: %w", errLogCorrupt, err)
		}
		scan.state, scan.entries = state, entries
		if kind == atomicState {
			scan.states++
		}
		base = true
		offset += total
	}
	if !base {
		return atomicScan{}, fmt.Errorf("%w: missing atomic base", errLogCorrupt)
	}
	scan.validEnd = offset
	return scan, nil
}

// walFixture — стоп-набор корпуса: снимок 10/2, терм 3, голос -1, суффикс
// записей с 11 до 10+count.
type walFixture struct {
	state   contract.PersistentState
	entries []encodedLogEntry
}

func c1025Cmd128() []byte {
	// KVC1 Put ID=1 key='k' value=87B — 128 bytes вместе с заголовком;
	// здесь важна только длина Data, KVC1 не разбирается хранилищем.
	return bytes.Repeat([]byte{'v'}, 128)
}

func newWALFixture(t testing.TB, cfg contract.Configuration, count int, payload []byte, typ contract.LogType) walFixture {
	t.Helper()
	state := contract.PersistentState{
		CurrentTerm: 3, VotedFor: -1, LastSnapshotIndex: 10, LastSnapshotTerm: 2,
		SnapshotID: "2-10-1", SnapshotConfigIndex: 0, SnapshotConfiguration: cfg,
	}
	logEntries := make([]contract.LogEntry, 0, count)
	for i := range count {
		logEntries = append(logEntries, contract.LogEntry{Index: 11 + i, Term: 2, Type: typ, Data: payload})
	}
	encoded, err := encodeLogEntries(logEntries)
	if err != nil {
		t.Fatal(err)
	}
	return walFixture{state: state, entries: encoded}
}

func walEmptyFixture() walFixture {
	return walFixture{state: contract.PersistentState{
		CurrentTerm: 0, VotedFor: -1, LastSnapshotIndex: -1, LastSnapshotTerm: -1, SnapshotConfigIndex: -1,
	}}
}

func walFile(packets ...[]byte) []byte {
	file := encodeAtomicHeader()
	for _, p := range packets {
		file = append(file, p...)
	}
	return file
}

func TestCodec1025WAL(t *testing.T) {
	t.Run("base-equivalence", testWALBaseEquivalence)
	t.Run("build-matrix", testWALBuildMatrix)
	t.Run("malformed", testWALMalformed)
	t.Run("truncation", testWALTruncation)
	t.Run("state-threshold", testWALStateThreshold)
	t.Run("corpus", testWALCorpus)
}

// walFixtures — опоры Q3/Q25/Q1000 и размеры суффикса корпуса.
func walFixtures(t *testing.T) map[string]walFixture {
	t.Helper()
	out := map[string]walFixture{"empty": walEmptyFixture()}
	for _, q := range []struct{ name, comp, cls string }{
		{"Q3", "V", "D32"}, {"Q25", "N", "D96"}, {"Q1000", "N", "D240"},
	} {
		n := map[string]int{"Q3": 3, "Q25": 25, "Q1000": 1000}[q.name]
		cfg := c1025Config(c1025QServers(q.comp, n, q.cls))
		out[q.name+"-L0"] = newWALFixture(t, cfg, 0, nil, contract.LogNoop)
		out[q.name+"-L1-Noop"] = newWALFixture(t, cfg, 1, nil, contract.LogNoop)
		out[q.name+"-L1-Cmd128"] = newWALFixture(t, cfg, 1, c1025Cmd128(), contract.LogCommand)
		out[q.name+"-L1024-Cmd128"] = newWALFixture(t, cfg, 1024, c1025Cmd128(), contract.LogCommand)
	}
	return out
}

// testWALBaseEquivalence: копия с gob-R даёт те же bytes, результат и
// ошибки, что действующий код, на корпусе и на повреждённых пакетах.
func testWALBaseEquivalence(t *testing.T) {
	for name, fx := range walFixtures(t) {
		for _, kind := range []byte{atomicBase, atomicAppend, atomicState} {
			entries := fx.entries
			if kind == atomicState {
				entries = nil
			}
			prod, prodErr := encodeAtomicPacket(kind, fx.state, entries)
			copyBytes, copyErr := encodeAtomicPacket1025(walBuildGob, kind, fx.state, entries)
			if !bytes.Equal(prod, copyBytes) || fmt.Sprint(prodErr) != fmt.Sprint(copyErr) {
				t.Fatalf("%s kind %d: copy bytes differ from production", name, kind)
			}
			if prodErr != nil {
				continue
			}
			compareWALDecode(t, name, prod[logBatchHeaderSize:len(prod)-logFooterSize], uint64(len(entries)))
		}
	}
	for name, body := range walMalformedBodies(t) {
		compareWALDecode(t, name, body.data, body.count)
	}
}

func compareWALDecode(t *testing.T, name string, body []byte, count uint64) {
	t.Helper()
	ps, pe, perr := decodeAtomicBody(body, count)
	cs, ce, cerr := decodeAtomicBody1025(walBuildGob, body, count)
	if !reflect.DeepEqual(ps, cs) || !reflect.DeepEqual(pe, ce) || fmt.Sprint(perr) != fmt.Sprint(cerr) {
		t.Fatalf("%s: copy decode differs: %v / %v", name, perr, cerr)
	}
}

type walBody struct {
	data  []byte
	count uint64
}

// walMalformedBodies — тела пакетов с повреждённым R; используются и для
// эквивалентности копии, и для отказов кандидата.
func walMalformedBodies(t *testing.T) map[string]walBody {
	t.Helper()
	fx := newWALFixture(t, c1025Config(c1025QServers("V", 3, "D32")), 1, nil, contract.LogNoop)
	out := map[string]walBody{}
	for name, config := range map[string][]byte{
		"R-garbage":     {0xde, 0xad},
		"R-gob-tail":    append(mustWALConfig(t, walBuildGob, fx.state.SnapshotConfiguration), 0x01),
		"R-gob-zero":    append(mustWALConfig(t, walBuildGob, fx.state.SnapshotConfiguration), 0x00, 0x00),
		"R-cfc1":        mustWALConfig(t, walBuildCFC1, fx.state.SnapshotConfiguration),
		"R-cfc1-tail":   append(mustWALConfig(t, walBuildCFC1, fx.state.SnapshotConfiguration), 0x00),
		"R-two-gob-msg": append(mustWALConfig(t, walBuildGob, fx.state.SnapshotConfiguration), mustWALConfig(t, walBuildGob, fx.state.SnapshotConfiguration)...),
	} {
		packet, err := atomicPacketWithConfig1025(atomicBase, fx.state, fx.entries, config)
		if err != nil {
			t.Fatal(err)
		}
		out[name] = walBody{data: packet[logBatchHeaderSize : len(packet)-logFooterSize], count: 1}
	}
	empty := walEmptyFixture()
	withConfig, err := atomicPacketWithConfig1025(atomicBase, empty.state, nil, []byte{1})
	if err != nil {
		t.Fatal(err)
	}
	out["emptyID-nonempty-config"] = walBody{data: withConfig[logBatchHeaderSize : len(withConfig)-logFooterSize]}
	noConfig, err := atomicPacketWithConfig1025(atomicBase, fx.state, fx.entries, nil)
	if err != nil {
		t.Fatal(err)
	}
	out["nonemptyID-zero-config"] = walBody{data: noConfig[logBatchHeaderSize : len(noConfig)-logFooterSize], count: 1}
	return out
}

func mustWALConfig(t *testing.T, build walBuild, cfg contract.Configuration) []byte {
	t.Helper()
	data, err := encodeWALConfig1025(build, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// testWALBuildMatrix — таблица формата: empty R допустим в обеих сборках,
// R иного представления отвергается до возврата состояния.
func testWALBuildMatrix(t *testing.T) {
	cfg := c1025Config(c1025QServers("V", 3, "D32"))
	fx := newWALFixture(t, cfg, 2, nil, contract.LogNoop)
	empty := walEmptyFixture()
	for _, writer := range []walBuild{walBuildGob, walBuildCFC1} {
		for _, reader := range []walBuild{walBuildGob, walBuildCFC1} {
			for _, layout := range []string{"Base", "Base+Append", "Base+State"} {
				file := walLayout(t, writer, fx, layout)
				scan, err := scanAtomicFile1025(reader, file)
				if (err == nil) != (writer == reader) {
					t.Fatalf("writer %v reader %v %s: err = %v", writer, reader, layout, err)
				}
				if err == nil && !reflect.DeepEqual(scan.state.SnapshotConfiguration, cfg) {
					t.Fatalf("writer %v %s: X differs", writer, layout)
				}
				emptyFile := walLayout(t, writer, empty, layout)
				if _, err := scanAtomicFile1025(reader, emptyFile); err != nil {
					t.Fatalf("empty R writer %v reader %v %s: %v", writer, reader, layout, err)
				}
			}
		}
	}
}

func walLayout(t *testing.T, build walBuild, fx walFixture, layout string) []byte {
	t.Helper()
	first := fx.entries
	var tail []encodedLogEntry
	if layout == "Base+Append" && len(first) > 0 {
		first, tail = fx.entries[:1], fx.entries[1:]
	}
	if layout == "Base+Append" && len(first) == 0 {
		next, err := encodeLogEntries([]contract.LogEntry{{Index: 0, Term: 0, Type: contract.LogNoop}})
		if err != nil {
			t.Fatal(err)
		}
		tail = next
	}
	packets := [][]byte{mustPacket(t, build, atomicBase, fx.state, first)}
	switch layout {
	case "Base+Append":
		packets = append(packets, mustPacket(t, build, atomicAppend, fx.state, tail))
	case "Base+State":
		next := fx.state
		next.CurrentTerm++
		packets = append(packets, mustPacket(t, build, atomicState, next, nil))
	}
	return walFile(packets...)
}

//nolint:gocritic // Копия значения, как у кодировщика.
func mustPacket(t *testing.T, build walBuild, kind byte, state contract.PersistentState, entries []encodedLogEntry) []byte {
	t.Helper()
	packet, err := encodeAtomicPacket1025(build, kind, state, entries)
	if err != nil {
		t.Fatal(err)
	}
	return packet
}

func testWALMalformed(t *testing.T) {
	bodies := walMalformedBodies(t)
	want := map[string]map[walBuild]bool{ // true — принимается
		"R-garbage":  {walBuildGob: false, walBuildCFC1: false},
		"R-gob-tail": {walBuildGob: false, walBuildCFC1: false},
		// Факт действующего кода: gob пропускает сообщения нулевой длины,
		// поэтому нулевые байты после состава в gob-R принимаются.
		"R-gob-zero":              {walBuildGob: true, walBuildCFC1: false},
		"R-cfc1":                  {walBuildGob: false, walBuildCFC1: true},
		"R-cfc1-tail":             {walBuildGob: false, walBuildCFC1: false},
		"R-two-gob-msg":           {walBuildGob: false, walBuildCFC1: false},
		"emptyID-nonempty-config": {walBuildGob: false, walBuildCFC1: false},
		"nonemptyID-zero-config":  {walBuildGob: false, walBuildCFC1: false},
	}
	for name, body := range bodies {
		for build, ok := range want[name] {
			_, _, err := decodeAtomicBody1025(build, body.data, body.count)
			if (err == nil) != ok {
				t.Fatalf("%s %v: err = %v, want accept=%v", name, build, err, ok)
			}
			if err != nil && !errors.Is(err, errLogCorrupt) {
				t.Fatalf("%s %v: error is not corruption: %v", name, build, err)
			}
		}
	}
	cfg := c1025Config(c1025QServers("V", 3, "D32"))
	fx := newWALFixture(t, cfg, 1, nil, contract.LogNoop)
	for _, build := range []walBuild{walBuildGob, walBuildCFC1} {
		good := mustPacket(t, build, atomicBase, fx.state, fx.entries)
		cases := map[string][]byte{
			"bad-magic":      bytes.Clone(good),
			"reserved":       bytes.Clone(good),
			"corrupted-crc":  bytes.Clone(good),
			"mixed-repr":     walFile(good, mustPacket(t, 1-build, atomicState, fx.state, nil)),
			"semantic-suffr": walFile(mustPacket(t, build, atomicBase, withSuffrage(fx.state, 3), fx.entries)),
		}
		cases["bad-magic"][0] = 'X'
		cases["reserved"][5] = 1
		cases["corrupted-crc"][logBatchHeaderSize+60] ^= 0xff
		for name, data := range cases {
			if !strings.HasPrefix(name, "mixed") && !strings.HasPrefix(name, "semantic") {
				data = walFile(data)
			}
			if _, err := scanAtomicFile1025(build, data); err == nil {
				t.Fatalf("%v %s accepted", build, name)
			}
		}
		// Повреждённый R при верной внешней CRC отвергается разбором R.
		bad := bytes.Clone(mustWALConfig(t, build, cfg))
		bad[len(bad)-1] ^= 0x01
		bad = bad[:len(bad)-1]
		packet, err := atomicPacketWithConfig1025(atomicBase, fx.state, fx.entries, bad)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := scanAtomicFile1025(build, walFile(packet)); err == nil {
			t.Fatalf("%v: corrupted R with valid CRC accepted", build)
		}
	}
}

//nolint:gocritic // Копия значения отделяет изменённый состав.
func withSuffrage(state contract.PersistentState, suffrage contract.ServerSuffrage) contract.PersistentState {
	servers := append([]contract.ConfigServer(nil), state.SnapshotConfiguration.ConfigServers...)
	servers[len(servers)-1].Suffrage = suffrage
	state.SnapshotConfiguration.ConfigServers = servers
	return state
}

// testWALTruncation: усечение первого Base на любом смещении — отказ;
// усечение последующего пакета — хвост, как у действующего кода.
func testWALTruncation(t *testing.T) {
	fx := newWALFixture(t, c1025Config(c1025QServers("V", 3, "D32")), 1, nil, contract.LogNoop)
	for _, build := range []walBuild{walBuildGob, walBuildCFC1} {
		base := mustPacket(t, build, atomicBase, fx.state, fx.entries)
		file := walFile(base)
		for n := range len(file) {
			if _, err := scanAtomicFile1025(build, file[:n]); err == nil {
				t.Fatalf("%v: truncation at %d accepted", build, n)
			}
		}
		next := fx.state
		next.CurrentTerm++
		full := walFile(base, mustPacket(t, build, atomicState, next, nil))
		for n := len(file) + 1; n < len(full); n++ {
			scan, err := scanAtomicFile1025(build, full[:n])
			if err != nil || !scan.tail || scan.validEnd != len(file) {
				t.Fatalf("%v: tail at %d = %+v, %v", build, n, scan.tail, err)
			}
		}
	}
}

// testWALStateThreshold: число State-пакетов считается одинаково при
// любом представлении R; порог 4096 задаёт вызывающий.
func testWALStateThreshold(t *testing.T) {
	fx := newWALFixture(t, c1025Config(c1025QServers("V", 3, "D32")), 1, nil, contract.LogNoop)
	for _, build := range []walBuild{walBuildGob, walBuildCFC1} {
		packets := [][]byte{mustPacket(t, build, atomicBase, fx.state, fx.entries)}
		state := fx.state
		for range atomicStateLimit {
			state.CurrentTerm++
			packets = append(packets, mustPacket(t, build, atomicState, state, nil))
		}
		scan, err := scanAtomicFile1025(build, walFile(packets...))
		if err != nil || scan.states != atomicStateLimit {
			t.Fatalf("%v: states = %d, %v", build, scan.states, err)
		}
	}
}

// testWALCorpus: каждый состав Q корпуса проходит обе сборки с тем же X.
func testWALCorpus(t *testing.T) {
	rows := c1025Rows(c1025LoadCorpus(t), "./pkg/raft/store", "TestCodec1025WAL")
	for _, row := range rows {
		servers, err := c1025ParseQ(row.CaseID)
		if err != nil {
			continue
		}
		if c1025CanonX(servers) != row.ExpectedSHA {
			t.Fatalf("%s: generator X differs from corpus", row.CaseID)
		}
		fx := newWALFixture(t, c1025Config(servers), 1, nil, contract.LogNoop)
		for _, build := range []walBuild{walBuildGob, walBuildCFC1} {
			scan, err := scanAtomicFile1025(build, walFile(mustPacket(t, build, atomicBase, fx.state, fx.entries)))
			if err != nil {
				t.Fatalf("%s %v: %v", row.CaseID, build, err)
			}
			if got := c1025CanonConfigStore(scan.state.SnapshotConfiguration); got != row.ExpectedSHA {
				t.Fatalf("%s %v: X differs", row.CaseID, build)
			}
		}
	}
	t.Logf("assigned rows %d (Q rows checked; others skipped)", len(rows))
}

func c1025CanonConfigStore(cfg contract.Configuration) string {
	servers := make([]c1025Server, 0, len(cfg.ConfigServers))
	for _, s := range cfg.ConfigServers {
		servers = append(servers, c1025Server{ID: int(s.ID), Suffrage: int(s.Suffrage), Address: string(s.Address)})
	}
	return c1025CanonX(servers)
}
