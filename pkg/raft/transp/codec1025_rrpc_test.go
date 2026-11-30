package transp

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

const (
	rrpcHeaderSize = 16
	rrpcVersion    = 1
	rrpcChunk      = 32 << 10
	rrpcEntryMin   = 33
)

// Виды сообщений; ответ = запрос | 128.
const (
	rrpcAE      byte = 1
	rrpcVote    byte = 2
	rrpcPreVote byte = 3
	rrpcTimeout byte = 4
	rrpcInstall byte = 5
	rrpcReply   byte = 128
)

var rrpcMagic = []byte{0x00, 'R', 'P', 'C'}

var (
	errRRPCHeader   = errors.New("rrpc1: bad frame header")
	errRRPCKind     = errors.New("rrpc1: unexpected message kind")
	errRRPCShort    = errors.New("rrpc1: truncated payload")
	errRRPCTrailing = errors.New("rrpc1: trailing payload data")
	errRRPCBool     = errors.New("rrpc1: invalid bool")
	errRRPCBytes    = errors.New("rrpc1: invalid bytes field")
	errRRPCCount    = errors.New("rrpc1: entry count exceeds payload")
	errRRPCRange    = errors.New("rrpc1: value exceeds platform int")
	errRRPCDataSize = errors.New("rrpc1: invalid snapshot data size")
)

// rrpcWriter собирает payload; поля пишутся по одному, без памяти структур.
type rrpcWriter struct{ buf []byte }

func (w *rrpcWriter) i64(v int)    { w.buf = binary.BigEndian.AppendUint64(w.buf, uint64(int64(v))) }
func (w *rrpcWriter) u64(v uint64) { w.buf = binary.BigEndian.AppendUint64(w.buf, v) }
func (w *rrpcWriter) header(h contract.RPCHeader) {
	w.i64(h.ProtocolVersion)
	w.i64(h.ServerID)
}

func (w *rrpcWriter) boolean(v bool) {
	if v {
		w.buf = append(w.buf, 1)
	} else {
		w.buf = append(w.buf, 0)
	}
}

func (w *rrpcWriter) str(s string) {
	w.u64(uint64(len(s)))
	w.buf = append(w.buf, s...)
}

func (w *rrpcWriter) bytesField(b []byte) {
	w.boolean(b != nil)
	w.u64(uint64(len(b)))
	w.buf = append(w.buf, b...)
}

// rrpcFrame добавляет заголовок 16 bytes.
func rrpcFrame(kind byte, payload []byte) []byte {
	out := make([]byte, 0, rrpcHeaderSize+len(payload))
	out = append(out, rrpcMagic...)
	out = append(out, rrpcVersion, kind, 0, 0)
	out = binary.BigEndian.AppendUint64(out, uint64(len(payload)))
	return append(out, payload...)
}

// rrpcEncode кодирует запрос или ответ ожидаемого вида; errText — строка
// ошибки обработчика для ответа.
func rrpcEncode(kind byte, msg any, errText string) ([]byte, error) {
	w := &rrpcWriter{}
	if kind&rrpcReply != 0 {
		w.str(errText)
	}
	switch m := msg.(type) {
	case *contract.AppendEntriesArgs:
		w.header(m.RPCHeader)
		for _, v := range []int{m.Term, m.LeaderID, m.PrevLogIndex, m.PrevLogTerm, m.LeaderCommit} {
			w.i64(v)
		}
		w.u64(uint64(len(m.Entries)))
		for _, e := range m.Entries {
			w.i64(e.Index)
			w.i64(e.Term)
			w.i64(int(e.Type))
			w.bytesField(e.Data)
		}
	case *contract.RequestVoteArgs:
		w.header(m.RPCHeader)
		for _, v := range []int{m.Term, m.CandidateID, m.LastLogIndex, m.LastLogTerm} {
			w.i64(v)
		}
		w.boolean(m.LeadershipTransfer)
	case *contract.RequestPreVoteArgs:
		w.header(m.RPCHeader)
		for _, v := range []int{m.Term, m.LastLogIndex, m.LastLogTerm} {
			w.i64(v)
		}
	case *contract.TimeoutNowRequest:
		w.header(m.RPCHeader)
	case *contract.InstallSnapshotRequest:
		w.header(m.RPCHeader)
		for _, v := range []int{m.Term, m.LeaderID, m.LastLogIndex, m.LastLogTerm} {
			w.i64(v)
		}
		// Пустая конфигурация нормализуется: nil и empty пишутся одинаково.
		cfg := m.Configuration
		if len(cfg) == 0 {
			cfg = nil
		}
		w.bytesField(cfg)
		w.i64(m.ConfigIndex)
		w.u64(uint64(m.DataSize))
	case *contract.AppendEntriesReply:
		w.header(m.RPCHeader)
		w.i64(m.Term)
		w.boolean(m.Success)
		w.i64(m.ConflictIndex)
		w.i64(m.ConflictTerm)
	case *contract.RequestVoteReply:
		w.header(m.RPCHeader)
		w.i64(m.Term)
		w.boolean(m.VoteGranted)
	case *contract.RequestPreVoteReply:
		w.header(m.RPCHeader)
		w.i64(m.Term)
		w.boolean(m.VoteGranted)
	case *contract.TimeoutNowResponse:
		w.header(m.RPCHeader)
		w.boolean(m.Success)
		w.i64(m.Term)
	case *contract.InstallSnapshotResponse:
		w.header(m.RPCHeader)
		w.i64(m.Term)
		w.boolean(m.Success)
	default:
		return nil, fmt.Errorf("rrpc1: unsupported message %T", msg)
	}
	if rrpcKindOf(msg) != kind {
		return nil, errRRPCKind
	}
	return rrpcFrame(kind, w.buf), nil
}

func rrpcKindOf(msg any) byte {
	switch msg.(type) {
	case *contract.AppendEntriesArgs:
		return rrpcAE
	case *contract.RequestVoteArgs:
		return rrpcVote
	case *contract.RequestPreVoteArgs:
		return rrpcPreVote
	case *contract.TimeoutNowRequest:
		return rrpcTimeout
	case *contract.InstallSnapshotRequest:
		return rrpcInstall
	case *contract.AppendEntriesReply:
		return rrpcAE | rrpcReply
	case *contract.RequestVoteReply:
		return rrpcVote | rrpcReply
	case *contract.RequestPreVoteReply:
		return rrpcPreVote | rrpcReply
	case *contract.TimeoutNowResponse:
		return rrpcTimeout | rrpcReply
	case *contract.InstallSnapshotResponse:
		return rrpcInstall | rrpcReply
	}
	return 0
}

func rrpcKnownKind(kind byte) bool {
	base := kind &^ rrpcReply
	return base >= rrpcAE && base <= rrpcInstall
}

// rrpcReadFrame читает заголовок и payload ожидаемого вида. Payload
// накапливается блоками ≤32 KiB по мере прихода, без выделения по
// объявленной длине.
func rrpcReadFrame(r io.Reader, want byte) ([]byte, error) {
	var h [rrpcHeaderSize]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return nil, err
	}
	if !bytes.Equal(h[:4], rrpcMagic) || h[4] != rrpcVersion || h[6] != 0 || h[7] != 0 || !rrpcKnownKind(h[5]) {
		return nil, errRRPCHeader
	}
	if h[5] != want {
		return nil, errRRPCKind
	}
	length := binary.BigEndian.Uint64(h[8:])
	if length > uint64(math.MaxInt) {
		return nil, errRRPCHeader
	}
	var payload []byte
	limited := io.LimitReader(r, int64(length))
	chunk := make([]byte, rrpcChunk)
	for uint64(len(payload)) < length {
		n, err := limited.Read(chunk)
		payload = append(payload, chunk[:n]...)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	if uint64(len(payload)) != length {
		return nil, io.ErrUnexpectedEOF
	}
	return payload, nil
}

// rrpcReader последовательно разбирает payload и помнит первую ошибку.
type rrpcReader struct {
	data []byte
	err  error
}

func (r *rrpcReader) u64() uint64 {
	if r.err != nil {
		return 0
	}
	if len(r.data) < 8 {
		r.err = errRRPCShort
		return 0
	}
	v := binary.BigEndian.Uint64(r.data)
	r.data = r.data[8:]
	return v
}

func (r *rrpcReader) i64() int {
	v := int64(r.u64())
	if v < math.MinInt || v > math.MaxInt {
		r.fail(errRRPCRange)
	}
	return int(v)
}

func (r *rrpcReader) fail(err error) {
	if r.err == nil {
		r.err = err
	}
}

func (r *rrpcReader) boolean() bool {
	if r.err != nil {
		return false
	}
	if len(r.data) < 1 {
		r.err = errRRPCShort
		return false
	}
	b := r.data[0]
	r.data = r.data[1:]
	if b > 1 {
		r.fail(errRRPCBool)
	}
	return b == 1
}

func (r *rrpcReader) take(n uint64) []byte {
	if r.err != nil {
		return nil
	}
	if n > uint64(len(r.data)) {
		r.err = errRRPCShort
		return nil
	}
	out := r.data[:int(n)]
	r.data = r.data[int(n):]
	return out
}

func (r *rrpcReader) str() string { return string(r.take(r.u64())) }

func (r *rrpcReader) bytesField() []byte {
	present := r.boolean()
	n := r.u64()
	data := r.take(n)
	if r.err != nil {
		return nil
	}
	if !present {
		if n != 0 {
			r.fail(errRRPCBytes)
		}
		return nil
	}
	return append([]byte{}, data...)
}

func (r *rrpcReader) header() contract.RPCHeader {
	return contract.RPCHeader{ProtocolVersion: r.i64(), ServerID: r.i64()}
}

// rrpcDecode разбирает payload вида kind полностью; хвост — ошибка.
// Для ответа возвращает строку ошибки обработчика.
func rrpcDecode(kind byte, payload []byte) (any, string, error) {
	r := &rrpcReader{data: payload}
	var errText string
	if kind&rrpcReply != 0 {
		errText = r.str()
	}
	var msg any
	switch kind {
	case rrpcAE:
		m := &contract.AppendEntriesArgs{RPCHeader: r.header()}
		m.Term, m.LeaderID, m.PrevLogIndex, m.PrevLogTerm, m.LeaderCommit = r.i64(), r.i64(), r.i64(), r.i64(), r.i64()
		count := r.u64()
		if r.err == nil && count > uint64(len(r.data))/rrpcEntryMin {
			r.fail(errRRPCCount)
		}
		if r.err == nil && count > 0 {
			m.Entries = make([]contract.LogEntry, 0, int(count))
			for range count {
				e := contract.LogEntry{Index: r.i64(), Term: r.i64(), Type: contract.LogType(r.i64())}
				e.Data = r.bytesField()
				m.Entries = append(m.Entries, e)
			}
		}
		msg = m
	case rrpcVote:
		m := &contract.RequestVoteArgs{RPCHeader: r.header()}
		m.Term, m.CandidateID, m.LastLogIndex, m.LastLogTerm = r.i64(), r.i64(), r.i64(), r.i64()
		m.LeadershipTransfer = r.boolean()
		msg = m
	case rrpcPreVote:
		m := &contract.RequestPreVoteArgs{RPCHeader: r.header()}
		m.Term, m.LastLogIndex, m.LastLogTerm = r.i64(), r.i64(), r.i64()
		msg = m
	case rrpcTimeout:
		msg = &contract.TimeoutNowRequest{RPCHeader: r.header()}
	case rrpcInstall:
		m := &contract.InstallSnapshotRequest{RPCHeader: r.header()}
		m.Term, m.LeaderID, m.LastLogIndex, m.LastLogTerm = r.i64(), r.i64(), r.i64(), r.i64()
		if cfg := r.bytesField(); len(cfg) > 0 {
			m.Configuration = cfg
		}
		m.ConfigIndex = r.i64()
		m.DataSize = int64(r.u64())
		msg = m
	case rrpcAE | rrpcReply:
		m := &contract.AppendEntriesReply{RPCHeader: r.header()}
		m.Term, m.Success = r.i64(), r.boolean()
		m.ConflictIndex, m.ConflictTerm = r.i64(), r.i64()
		msg = m
	case rrpcVote | rrpcReply:
		m := &contract.RequestVoteReply{RPCHeader: r.header()}
		m.Term, m.VoteGranted = r.i64(), r.boolean()
		msg = m
	case rrpcPreVote | rrpcReply:
		m := &contract.RequestPreVoteReply{RPCHeader: r.header()}
		m.Term, m.VoteGranted = r.i64(), r.boolean()
		msg = m
	case rrpcTimeout | rrpcReply:
		m := &contract.TimeoutNowResponse{RPCHeader: r.header()}
		m.Success, m.Term = r.boolean(), r.i64()
		msg = m
	case rrpcInstall | rrpcReply:
		m := &contract.InstallSnapshotResponse{RPCHeader: r.header()}
		m.Term, m.Success = r.i64(), r.boolean()
		msg = m
	default:
		return nil, "", errRRPCKind
	}
	if r.err != nil {
		return nil, "", r.err
	}
	if len(r.data) != 0 {
		return nil, "", errRRPCTrailing
	}
	return msg, errText, nil
}

// rrpcCheckInstall — прежний семантический предел тела снимка до CM.
func rrpcCheckInstall(m *contract.InstallSnapshotRequest) error {
	if m.DataSize <= 0 || m.DataSize > maxSnapshotDataSize {
		return errRRPCDataSize
	}
	return nil
}

func TestCodec1025TCP(t *testing.T) {
	t.Run("golden", testRRPCGolden)
	t.Run("round-trip", testRRPCRoundTrip)
	t.Run("malformed", testRRPCMalformed)
	t.Run("disconnect-each-field", testRRPCDisconnect)
	t.Run("install-body", testRRPCInstallBody)
	t.Run("corpus", testRRPCCorpus)
}

var rrpcH = contract.RPCHeader{ProtocolVersion: 3, ServerID: 1}

// rrpcZero — нулевые сообщения каждого вида с H=(3,1).
func rrpcZero() map[byte]any {
	return map[byte]any{
		rrpcAE:                  &contract.AppendEntriesArgs{RPCHeader: rrpcH},
		rrpcVote:                &contract.RequestVoteArgs{RPCHeader: rrpcH},
		rrpcPreVote:             &contract.RequestPreVoteArgs{RPCHeader: rrpcH},
		rrpcTimeout:             &contract.TimeoutNowRequest{RPCHeader: rrpcH},
		rrpcInstall:             &contract.InstallSnapshotRequest{RPCHeader: rrpcH},
		rrpcAE | rrpcReply:      &contract.AppendEntriesReply{RPCHeader: rrpcH},
		rrpcVote | rrpcReply:    &contract.RequestVoteReply{RPCHeader: rrpcH},
		rrpcPreVote | rrpcReply: &contract.RequestPreVoteReply{RPCHeader: rrpcH},
		rrpcTimeout | rrpcReply: &contract.TimeoutNowResponse{RPCHeader: rrpcH},
		rrpcInstall | rrpcReply: &contract.InstallSnapshotResponse{RPCHeader: rrpcH},
	}
}

// rrpcGoldenHex выписан вручную по таблице: заголовок, H=(3,1), нули.
var rrpcGoldenHex = map[byte]string{
	rrpcAE: "0052504301010000 0000000000000040 0000000000000003 0000000000000001" +
		" 0000000000000000 0000000000000000 0000000000000000 0000000000000000 0000000000000000 0000000000000000",
	rrpcVote: "0052504301020000 0000000000000031 0000000000000003 0000000000000001" +
		" 0000000000000000 0000000000000000 0000000000000000 0000000000000000 00",
	rrpcPreVote: "0052504301030000 0000000000000028 0000000000000003 0000000000000001" +
		" 0000000000000000 0000000000000000 0000000000000000",
	rrpcTimeout: "0052504301040000 0000000000000010 0000000000000003 0000000000000001",
	rrpcInstall: "0052504301050000 0000000000000049 0000000000000003 0000000000000001" +
		" 0000000000000000 0000000000000000 0000000000000000 0000000000000000 00 0000000000000000" +
		" 0000000000000000 0000000000000000",
	rrpcAE | rrpcReply: "0052504301810000 0000000000000031 0000000000000000 0000000000000003 0000000000000001" +
		" 0000000000000000 00 0000000000000000 0000000000000000",
	rrpcVote | rrpcReply: "0052504301820000 0000000000000021 0000000000000000 0000000000000003 0000000000000001" +
		" 0000000000000000 00",
	rrpcPreVote | rrpcReply: "0052504301830000 0000000000000021 0000000000000000 0000000000000003 0000000000000001" +
		" 0000000000000000 00",
	rrpcTimeout | rrpcReply: "0052504301840000 0000000000000021 0000000000000000 0000000000000003 0000000000000001" +
		" 00 0000000000000000",
	rrpcInstall | rrpcReply: "0052504301850000 0000000000000021 0000000000000000 0000000000000003 0000000000000001" +
		" 0000000000000000 00",
}

func rrpcMustHex(t *testing.T, s string) []byte {
	t.Helper()
	out, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func testRRPCGolden(t *testing.T) {
	for kind, msg := range rrpcZero() {
		want := rrpcMustHex(t, rrpcGoldenHex[kind])
		got, err := rrpcEncode(kind, msg, "")
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("kind %d: %x, %v; want %x", kind, got, err, want)
		}
		payload, err := rrpcReadFrame(bytes.NewReader(want), kind)
		if err != nil {
			t.Fatal(err)
		}
		back, errText, err := rrpcDecode(kind, payload)
		if err != nil || errText != "" || !reflect.DeepEqual(back, msg) {
			t.Fatalf("kind %d: decode %+v, %v", kind, back, err)
		}
		if kind&rrpcReply != 0 {
			// error='x': U64=1 и 78 перед H.
			withErr, err := rrpcEncode(kind, msg, "x")
			if err != nil || !bytes.Contains(withErr, rrpcMustHex(t, "0000000000000001 78 0000000000000003")) {
				t.Fatalf("kind %d: error vector %x", kind, withErr)
			}
		}
	}
	// Нулевой DataSize структурно допустим, но отвергается семантикой до CM.
	if err := rrpcCheckInstall(&contract.InstallSnapshotRequest{}); !errors.Is(err, errRRPCDataSize) {
		t.Fatalf("zero DataSize = %v", err)
	}
}

func testRRPCRoundTrip(t *testing.T) {
	data := []byte("abc")
	msgs := []any{
		&contract.AppendEntriesArgs{RPCHeader: rrpcH, Term: 3, LeaderID: -1, PrevLogIndex: 10, PrevLogTerm: 2, LeaderCommit: -1,
			Entries: []contract.LogEntry{
				{Index: 11, Term: 2, Type: contract.LogNoop},
				{Index: 12, Term: 2, Type: contract.LogCommand, Data: []byte{}},
				{Index: 13, Term: 2, Type: contract.LogConfiguration, Data: data},
			}},
		&contract.RequestVoteArgs{RPCHeader: rrpcH, Term: 2, CandidateID: 7, LastLogIndex: -1, LastLogTerm: -1, LeadershipTransfer: true},
		&contract.RequestPreVoteArgs{RPCHeader: rrpcH, Term: 2, LastLogIndex: 5, LastLogTerm: 1},
		&contract.InstallSnapshotRequest{RPCHeader: rrpcH, Term: 3, LeaderID: 1, LastLogIndex: 10, LastLogTerm: 2,
			Configuration: data, ConfigIndex: 4, DataSize: 3},
		&contract.AppendEntriesReply{RPCHeader: rrpcH, Term: 2, Success: true, ConflictIndex: -1, ConflictTerm: -1},
		&contract.RequestVoteReply{RPCHeader: rrpcH, Term: 2, VoteGranted: true},
		&contract.RequestPreVoteReply{RPCHeader: rrpcH, Term: 2, VoteGranted: true},
		&contract.TimeoutNowResponse{RPCHeader: rrpcH, Success: true, Term: 2},
		&contract.InstallSnapshotResponse{RPCHeader: rrpcH, Term: 2, Success: true},
	}
	for _, msg := range msgs {
		kind := rrpcKindOf(msg)
		frame, err := rrpcEncode(kind, msg, "application error")
		if err != nil {
			t.Fatal(err)
		}
		payload, err := rrpcReadFrame(bytes.NewReader(frame), kind)
		if err != nil {
			t.Fatal(err)
		}
		back, errText, err := rrpcDecode(kind, payload)
		if err != nil || !reflect.DeepEqual(back, msg) {
			t.Fatalf("%T: %+v, %v", msg, back, err)
		}
		if kind&rrpcReply != 0 && errText != "application error" {
			t.Fatalf("%T: error text %q", msg, errText)
		}
	}
	// Install: nil и пустая конфигурация передаются одинаково и дают nil.
	for _, cfg := range [][]byte{nil, {}} {
		frame, err := rrpcEncode(rrpcInstall, &contract.InstallSnapshotRequest{RPCHeader: rrpcH, Configuration: cfg, DataSize: 3}, "")
		if err != nil {
			t.Fatal(err)
		}
		back, _, err := rrpcDecode(rrpcInstall, frame[rrpcHeaderSize:])
		if err != nil || back.(*contract.InstallSnapshotRequest).Configuration != nil {
			t.Fatalf("install config %v: %+v, %v", cfg, back, err)
		}
	}
}

func testRRPCMalformed(t *testing.T) {
	good := rrpcMustHex(t, rrpcGoldenHex[rrpcVote|rrpcReply])
	mutate := func(i int, b byte) []byte {
		out := bytes.Clone(good)
		out[i] = b
		return out
	}
	frames := map[string]struct {
		data []byte
		want byte
		err  error
	}{
		"wrong-reply-kind":  {good, rrpcAE | rrpcReply, errRRPCKind},
		"unknown-kind":      {mutate(5, 0x86), rrpcVote | rrpcReply, errRRPCHeader},
		"unsolicited-reply": {good, rrpcVote, errRRPCKind},
		"flags-nonzero":     {mutate(7, 1), rrpcVote | rrpcReply, errRRPCHeader},
		"version-2":         {mutate(4, 2), rrpcVote | rrpcReply, errRRPCHeader},
		"bad-magic":         {mutate(1, 'X'), rrpcVote | rrpcReply, errRRPCHeader},
	}
	for name, tc := range frames {
		if _, err := rrpcReadFrame(bytes.NewReader(tc.data), tc.want); !errors.Is(err, tc.err) {
			t.Fatalf("%s: %v; want %v", name, err, tc.err)
		}
	}
	payload := good[rrpcHeaderSize:]
	if _, _, err := rrpcDecode(rrpcVote|rrpcReply, append(bytes.Clone(payload[:len(payload)-1]), 2)); !errors.Is(err, errRRPCBool) {
		t.Fatalf("bool=2: %v", err)
	}
	if _, _, err := rrpcDecode(rrpcVote|rrpcReply, append(bytes.Clone(payload), 0)); !errors.Is(err, errRRPCTrailing) {
		t.Fatalf("payload overrun: %v", err)
	}
	ae := rrpcMustHex(t, rrpcGoldenHex[rrpcAE])[rrpcHeaderSize:]
	binary.BigEndian.PutUint64(ae[56:], math.MaxUint64)
	if _, _, err := rrpcDecode(rrpcAE, ae); !errors.Is(err, errRRPCCount) {
		t.Fatalf("entry count MaxUint64: %v", err)
	}
	install := &contract.InstallSnapshotRequest{RPCHeader: rrpcH, DataSize: maxSnapshotDataSize + 1}
	if err := rrpcCheckInstall(install); !errors.Is(err, errRRPCDataSize) {
		t.Fatalf("DataSize > 1 GiB: %v", err)
	}
	// Отсутствующие bytes с ненулевой длиной недопустимы.
	w := &rrpcWriter{}
	w.header(rrpcH)
	for range 4 {
		w.i64(0)
	}
	w.boolean(false)
	w.u64(1)
	w.buf = append(w.buf, 'a')
	w.i64(0)
	w.u64(3)
	if _, _, err := rrpcDecode(rrpcInstall, w.buf); !errors.Is(err, errRRPCBytes) {
		t.Fatalf("absent bytes with length: %v", err)
	}
	// Большая объявленная длина payload не вызывает выделения: обрыв.
	huge := rrpcFrame(rrpcVote|rrpcReply, nil)
	binary.BigEndian.PutUint64(huge[8:], 1<<40)
	if _, err := rrpcReadFrame(bytes.NewReader(huge), rrpcVote|rrpcReply); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("huge declared payload: %v", err)
	}
}

// testRRPCDisconnect: обрыв потока перед каждым байтом кадра — ошибка,
// синтетического ответа нет.
func testRRPCDisconnect(t *testing.T) {
	for kind, hexText := range rrpcGoldenHex {
		frame := rrpcMustHex(t, hexText)
		for n := range len(frame) {
			payload, err := rrpcReadFrame(bytes.NewReader(frame[:n]), kind)
			if err == nil {
				t.Fatalf("kind %d cut at %d accepted: %x", kind, n, payload)
			}
		}
	}
}

// testRRPCInstallBody: после кадра kind5 следуют ровно DataSize bytes тела,
// затем один кадр kind133; короткое и лишнее тело обнаруживаются.
func testRRPCInstallBody(t *testing.T) {
	req := &contract.InstallSnapshotRequest{RPCHeader: rrpcH, Term: 3, LeaderID: 1, DataSize: 3}
	frame, err := rrpcEncode(rrpcInstall, req, "")
	if err != nil {
		t.Fatal(err)
	}
	reply, err := rrpcEncode(rrpcInstall|rrpcReply, &contract.InstallSnapshotResponse{RPCHeader: rrpcH, Term: 3, Success: true}, "")
	if err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string][]byte{"exact": []byte("abc"), "short": []byte("ab"), "extra": []byte("abcd")} {
		stream := bytes.NewReader(append(append(bytes.Clone(frame), body...), reply...))
		payload, err := rrpcReadFrame(stream, rrpcInstall)
		if err != nil {
			t.Fatal(err)
		}
		msg, _, err := rrpcDecode(rrpcInstall, payload)
		if err != nil || rrpcCheckInstall(msg.(*contract.InstallSnapshotRequest)) != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got, err := io.ReadAll(io.LimitReader(stream, msg.(*contract.InstallSnapshotRequest).DataSize))
		if err != nil || len(got) != 3 {
			t.Fatalf("%s: body %q, %v", name, got, err)
		}
		_, err = rrpcReadFrame(stream, rrpcInstall|rrpcReply)
		if (err == nil) != (name == "exact") {
			t.Fatalf("%s: reply frame err = %v", name, err)
		}
	}
}

// testRRPCCorpus: строки golden корпуса совпадают с таблицей теста.
func testRRPCCorpus(t *testing.T) {
	rows := c1025Rows(c1025LoadCorpus(t), "./pkg/raft/transp", "TestCodec1025TCP")
	checked := 0
	for _, row := range rows {
		if !strings.HasPrefix(row.CaseID, "T-golden-kind") || row.ExpectedHex == "" {
			continue
		}
		var kind int
		if _, err := fmt.Sscanf(row.CaseID, "T-golden-kind%d", &kind); err != nil {
			t.Fatal(err)
		}
		if want := hex.EncodeToString(rrpcMustHex(t, rrpcGoldenHex[byte(kind)])); !strings.HasPrefix(want, row.ExpectedHex) &&
			!strings.HasPrefix(row.ExpectedHex, want) {
			t.Fatalf("%s: corpus %s, table %s", row.CaseID, row.ExpectedHex, want)
		}
		checked++
	}
	t.Logf("checked %d golden rows of %d assigned rows", checked, len(rows))
}
