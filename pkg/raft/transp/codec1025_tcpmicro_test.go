package transp

// TestCodec1025TCPMicro — измерение одного направления кодека через net.Pipe.
// Точка входа вызывается runner'ом; параметры задаются окружением. См.
// engineering-comparison-TASK-1025.md §3: cold 128 свежих stream,
// warm 100 прогревов + 1000 измеряемых; ресурсный проход на новом stream
// с новыми codecs/буферами; wire bytes обёрткой writer на выбранном
// направлении, для warm сброс счётчика после прогрева.
//
//	CODEC1025_CASE    — case_id строки T1025-TCPmicro-...;
//	CODEC1025_VARIANT — base (gob) | cand (RRPC1);
//	CODEC1025_PAIR    — номер пары;
//	CODEC1025_OUT     — путь raw JSON.
import (
	"bufio"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

type tcpMicroEnv struct {
	CaseID, Variant, Pair, Out string
}

type tcpMicroRaw struct {
	CaseID    string  `json:"case"`
	Variant   string  `json:"variant"`
	Pair      string  `json:"pair"`
	Kind      string  `json:"kind"`
	RPC       string  `json:"rpc"`
	Direction string  `json:"direction"`
	Warm      bool    `json:"warm"`
	NSOp      float64 `json:"ns/op"`
	BOP       float64 `json:"B/op"`
	AllocsOp  float64 `json:"allocs/op"`
	Bytes     int     `json:"bytes"`
	Ops       int     `json:"n_ops"`
	Valid     bool    `json:"valid"`
	Invalid   string  `json:"invalid_reason,omitempty"`
}

func TestCodec1025TCPMicro(t *testing.T) {
	env := tcpMicroEnv{
		CaseID: os.Getenv("CODEC1025_CASE"), Variant: os.Getenv("CODEC1025_VARIANT"),
		Pair: os.Getenv("CODEC1025_PAIR"), Out: os.Getenv("CODEC1025_OUT"),
	}
	if env.CaseID == "" {
		t.Skip("CODEC1025_CASE не задан: точка входа измерений вызывается только runner")
	}
	raw, err := runTCPMicroMeasure(t, &env)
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

// tcpMicroMsg — одно сообщение выбранного направления. Для gob request
// wire — точный аргумент tcpRPCRequest (указатель на частное представление
// AE либо на контрактный запрос); для reply gob пишет errText затем ответ.
// Для RRPC1 используется rrpcFrame того же kind.
type tcpMicroMsg struct {
	CaseID  string
	Kind    byte // rrpc kind (бит 128 для ответа)
	IsReply bool
	RPCType byte // тип транспорта gob (0..4)
	Msg     any  // контрактное сообщение (указатель)
	Wire    any  // аргумент tcpRPCRequest для gob request
	ErrText string
}

// tcpMicroParse разбирает case_id T1025-TCPmicro-<rpc>-<dir>-<temp>-<outcome>.
func tcpMicroParse(caseID string) (rpc, dir, temp, outcome string, err error) {
	rest := strings.TrimPrefix(caseID, "T1025-TCPmicro-")
	parts := strings.Split(rest, "-")
	if len(parts) != 4 {
		return "", "", "", "", fmt.Errorf("unexpected TCP micro case %q", caseID)
	}
	return parts[0], parts[1], parts[2], parts[3], nil
}

// tcpMicroMsgFor строит сообщение по case_id. Refusal-строки correctness-only
// runner не исполняет; измеряемое направление то же, что у success-строки.
func tcpMicroMsgFor(caseID string) (*tcpMicroMsg, error) {
	rpc, dir, temp, outcome, err := tcpMicroParse(caseID)
	if err != nil {
		return nil, err
	}
	if temp != "cold" && temp != "warm" {
		return nil, fmt.Errorf("unknown temperature %q in %s", temp, caseID)
	}
	if outcome != "success" && outcome != "refusal" {
		return nil, fmt.Errorf("unknown outcome %q in %s", outcome, caseID)
	}
	kinds := map[string]byte{"AE": rrpcAE, "Vote": rrpcVote, "PreVote": rrpcPreVote,
		"Timeout": rrpcTimeout, "Install": rrpcInstall}
	types := map[string]byte{"AE": _rpcAppendEntries, "Vote": _rpcRequestVote,
		"PreVote": _rpcRequestPreVote, "Timeout": _rpcTimeoutNow, "Install": _rpcInstallSnapshot}
	kind, ok := kinds[rpc]
	if !ok {
		return nil, fmt.Errorf("unknown RPC %q in %s", rpc, caseID)
	}
	h := contract.RPCHeader{ProtocolVersion: 3, ServerID: 1}
	m := &tcpMicroMsg{CaseID: caseID, Kind: kind, IsReply: dir == "reply", RPCType: types[rpc]}
	switch rpc {
	case "AE":
		if m.IsReply {
			m.Msg = &contract.AppendEntriesReply{RPCHeader: h, Term: 3, Success: true, ConflictIndex: 0, ConflictTerm: 0}
		} else {
			m.Msg = &contract.AppendEntriesArgs{RPCHeader: h, Term: 3, LeaderID: 1, PrevLogIndex: 10,
				PrevLogTerm: 2, Entries: nil, LeaderCommit: 0}
			w := appendEntriesToWire(m.Msg.(*contract.AppendEntriesArgs))
			m.Wire = &w
		}
	case "Vote":
		if m.IsReply {
			m.Msg = &contract.RequestVoteReply{RPCHeader: h, Term: 3, VoteGranted: true}
		} else {
			m.Msg = &contract.RequestVoteArgs{RPCHeader: h, Term: 3, CandidateID: 1,
				LastLogIndex: 10, LastLogTerm: 2, LeadershipTransfer: false}
			m.Wire = m.Msg
		}
	case "PreVote":
		if m.IsReply {
			m.Msg = &contract.RequestPreVoteReply{RPCHeader: h, Term: 3, VoteGranted: true}
		} else {
			m.Msg = &contract.RequestPreVoteArgs{RPCHeader: h, Term: 3, LastLogIndex: 10, LastLogTerm: 2}
			m.Wire = m.Msg
		}
	case "Timeout":
		if m.IsReply {
			m.Msg = &contract.TimeoutNowResponse{RPCHeader: h, Term: 3, Success: true}
		} else {
			m.Msg = &contract.TimeoutNowRequest{RPCHeader: h}
			m.Wire = m.Msg
		}
	case "Install":
		cfg := c1025Config(c1025QServers("V", 3, "D32"))
		configBytes, err := json.Marshal(cfg)
		if err != nil {
			return nil, err
		}
		if m.IsReply {
			m.Msg = &contract.InstallSnapshotResponse{RPCHeader: h, Term: 3, Success: true}
		} else {
			m.Msg = &contract.InstallSnapshotRequest{RPCHeader: h, Term: 3, LeaderID: 1,
				LastLogIndex: 10, LastLogTerm: 2, Configuration: configBytes, ConfigIndex: 0, DataSize: 65536}
			m.Wire = m.Msg
		}
	default:
		return nil, fmt.Errorf("unknown RPC %q in %s", rpc, caseID)
	}
	if m.IsReply {
		m.Kind |= rrpcReply
	}
	return m, nil
}

// countingWriter считает байты, прошедшие через обёртку writer.
type countingWriter struct {
	w     net.Conn
	count int
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.count += n
	return n, err
}

func (c *countingWriter) reset() { c.count = 0 }

// tcpMicroDeepEqual — DeepEqual, приравнивающий nil и пустой слайс и
// указатель к значению: сетевое представление AE нормализует nil entries
// в пустой слайс, gob декодирует контрактный запрос по значению.
func tcpMicroDeepEqual(a, b any) bool {
	if a == nil || b == nil {
		return a == b
	}
	av, bv := reflect.ValueOf(a), reflect.ValueOf(b)
	if av.Kind() == reflect.Ptr && bv.Kind() != reflect.Ptr {
		return tcpMicroDeepEqual(av.Elem().Interface(), b)
	}
	if bv.Kind() == reflect.Ptr && av.Kind() != reflect.Ptr {
		return tcpMicroDeepEqual(a, bv.Elem().Interface())
	}
	if av.Type() != bv.Type() {
		return false
	}
	switch av.Kind() {
	case reflect.Ptr:
		return tcpMicroDeepEqual(av.Elem().Interface(), bv.Elem().Interface())
	case reflect.Struct:
		for i := 0; i < av.NumField(); i++ {
			if !tcpMicroDeepEqual(av.Field(i).Interface(), bv.Field(i).Interface()) {
				return false
			}
		}
		return true
	case reflect.Slice:
		if av.Len() != bv.Len() {
			return false
		}
		for i := 0; i < av.Len(); i++ {
			if !tcpMicroDeepEqual(av.Index(i).Interface(), bv.Index(i).Interface()) {
				return false
			}
		}
		return true
	default:
		return reflect.DeepEqual(a, b)
	}
}

// tcpMicroStream — одна пара net.Pipe с буферами, codec и замыканиями
// send/recv для выбранного направления. recv декодирует и сверяет сообщение.
type tcpMicroStream struct {
	c1, c2 net.Conn
	cw     *countingWriter
	send   func() error
	recv   func() error
}

func newTCPMicroStream(t *testing.T, m *tcpMicroMsg, variant string) *tcpMicroStream {
	t.Helper()
	c1, c2 := net.Pipe()
	cw := &countingWriter{w: c1}
	bw := bufio.NewWriterSize(cw, 64<<10)
	var send, recv func() error
	if variant == "cand" {
		frame, err := rrpcEncode(m.Kind, m.Msg, m.ErrText)
		if err != nil {
			t.Fatalf("rrpcEncode: %v", err)
		}
		send = func() error {
			if _, err := bw.Write(frame); err != nil {
				return err
			}
			return bw.Flush()
		}
		recv = func() error {
			payload, err := rrpcReadFrame(c2, m.Kind)
			if err != nil {
				return err
			}
			got, errText, err := rrpcDecode(m.Kind, payload)
			if err != nil {
				return err
			}
			if errText != m.ErrText {
				return fmt.Errorf("rrpc errText %q, want %q", errText, m.ErrText)
			}
			if !tcpMicroDeepEqual(got, m.Msg) {
				return fmt.Errorf("rrpc decode mismatch: %#v, want %#v", got, m.Msg)
			}
			return nil
		}
	} else {
		enc := gob.NewEncoder(bw)
		dec := gob.NewDecoder(c2)
		if m.IsReply {
			send = func() error {
				if err := enc.Encode(m.ErrText); err != nil {
					return err
				}
				if err := enc.Encode(m.Msg); err != nil {
					return err
				}
				return bw.Flush()
			}
			recv = func() error {
				var et string
				if err := dec.Decode(&et); err != nil {
					return err
				}
				if et != m.ErrText {
					return fmt.Errorf("gob errText %q, want %q", et, m.ErrText)
				}
				got := reflect.New(reflect.TypeOf(m.Msg).Elem()).Interface()
				if err := dec.Decode(got); err != nil {
					return err
				}
				if !tcpMicroDeepEqual(got, m.Msg) {
					return fmt.Errorf("gob reply mismatch: %#v, want %#v", got, m.Msg)
				}
				return nil
			}
		} else {
			send = func() error {
				if err := enc.Encode(tcpRPCRequest{Type: m.RPCType, Args: m.Wire}); err != nil {
					return err
				}
				return bw.Flush()
			}
			recv = func() error {
				var req tcpRPCRequest
				if err := dec.Decode(&req); err != nil {
					return err
				}
				cmd, err := normalizeRPCCommand(req.Type, req.Args)
				if err != nil {
					return err
				}
				if !tcpMicroDeepEqual(cmd, m.Msg) {
					return fmt.Errorf("gob request mismatch: %#v, want %#v", cmd, m.Msg)
				}
				return nil
			}
		}
	}
	return &tcpMicroStream{c1: c1, c2: c2, cw: cw, send: send, recv: recv}
}

func (s *tcpMicroStream) close() {
	_ = s.c1.Close()
	_ = s.c2.Close()
}

// tcpMicroRun прогоняет count операций send/recv одного направления и
// возвращает суммарные ns, wire bytes и число операций. Для warm — один
// stream, 100 прогревов вне интервала, затем count измеряемых; приёмный
// цикл существует до таймера (нет горутины на сообщение). Для cold —
// count свежих stream, интервал включает создание stream, codec, горутины,
// Close и join.
func tcpMicroRun(t *testing.T, m *tcpMicroMsg, variant string, warm bool, count int) (totalNS, totalBytes int64, err error) {
	t.Helper()
	const warmup = 100
	if warm {
		s := newTCPMicroStream(t, m, variant)
		ack := make(chan error, warmup+count+1)
		go func() {
			for range warmup + count {
				ack <- s.recv()
			}
		}()
		for i := 0; i < warmup; i++ {
			if err := s.send(); err != nil {
				s.close()
				return 0, 0, err
			}
			if err := <-ack; err != nil {
				s.close()
				return 0, 0, err
			}
		}
		s.cw.reset()
		start := time.Now()
		for i := 0; i < count; i++ {
			if err := s.send(); err != nil {
				s.close()
				return 0, 0, err
			}
			if err := <-ack; err != nil {
				s.close()
				return 0, 0, err
			}
		}
		totalNS = time.Since(start).Nanoseconds()
		totalBytes = int64(s.cw.count)
		s.close()
		return totalNS, totalBytes, nil
	}
	var nsSum int64
	for i := 0; i < count; i++ {
		s := newTCPMicroStream(t, m, variant)
		errCh := make(chan error, 1)
		go func() { errCh <- s.recv() }()
		start := time.Now()
		if err := s.send(); err != nil {
			s.close()
			return 0, 0, err
		}
		if err := <-errCh; err != nil {
			s.close()
			return 0, 0, err
		}
		nsSum += time.Since(start).Nanoseconds()
		totalBytes += int64(s.cw.count)
		s.close()
	}
	return nsSum, totalBytes, nil
}

// tcpMicroResource измеряет B/op и allocs/op на новом stream с новыми
// codecs/буферами; ReadMemStats вне интервала. Cold: H0 до первой пары
// stream, H1 после последнего Close/join. Warm: H0 после прогрева,
// H1 до Close/join. Другой работы между H0/H1 нет.
func tcpMicroResource(t *testing.T, m *tcpMicroMsg, variant string, warm bool, count int) (bPerOp, allocsPerOp float64, err error) {
	t.Helper()
	const warmup = 100
	var h0, h1 runtime.MemStats
	if warm {
		s := newTCPMicroStream(t, m, variant)
		ack := make(chan error, warmup+count+1)
		go func() {
			for range warmup + count {
				ack <- s.recv()
			}
		}()
		for i := 0; i < warmup; i++ {
			if err := s.send(); err != nil {
				s.close()
				return 0, 0, err
			}
			if err := <-ack; err != nil {
				s.close()
				return 0, 0, err
			}
		}
		runtime.ReadMemStats(&h0)
		for i := 0; i < count; i++ {
			if err := s.send(); err != nil {
				s.close()
				return 0, 0, err
			}
			if err := <-ack; err != nil {
				s.close()
				return 0, 0, err
			}
		}
		runtime.ReadMemStats(&h1)
		s.close()
	} else {
		runtime.ReadMemStats(&h0)
		for i := 0; i < count; i++ {
			s := newTCPMicroStream(t, m, variant)
			errCh := make(chan error, 1)
			go func() { errCh <- s.recv() }()
			if err := s.send(); err != nil {
				s.close()
				return 0, 0, err
			}
			if err := <-errCh; err != nil {
				s.close()
				return 0, 0, err
			}
			s.close()
		}
		runtime.ReadMemStats(&h1)
	}
	n := float64(count)
	return float64(h1.TotalAlloc-h0.TotalAlloc) / n, float64(h1.Mallocs-h0.Mallocs) / n, nil
}

func runTCPMicroMeasure(t *testing.T, env *tcpMicroEnv) (*tcpMicroRaw, error) {
	m, err := tcpMicroMsgFor(env.CaseID)
	if err != nil {
		return nil, err
	}
	if env.Variant != "base" && env.Variant != "cand" {
		return nil, fmt.Errorf("unknown variant %q", env.Variant)
	}
	rpc, dir, temp, _, _ := tcpMicroParse(env.CaseID)
	warm := temp == "warm"
	raw := &tcpMicroRaw{CaseID: env.CaseID, Variant: env.Variant, Pair: env.Pair,
		Kind: rpc + "-" + dir, RPC: rpc, Direction: dir, Warm: warm}
	if warm {
		totalNS, totalBytes, err := tcpMicroRun(t, m, env.Variant, true, 1000)
		if err != nil {
			raw.Valid, raw.Invalid = false, err.Error()
			return raw, nil
		}
		raw.NSOp = float64(totalNS) / 1000
		raw.Bytes = int(totalBytes / 1000)
		raw.Ops = 1000
	} else {
		totalNS, totalBytes, err := tcpMicroRun(t, m, env.Variant, false, 128)
		if err != nil {
			raw.Valid, raw.Invalid = false, err.Error()
			return raw, nil
		}
		raw.NSOp = float64(totalNS) / 128
		raw.Bytes = int(totalBytes / 128)
		raw.Ops = 128
	}
	b, a, err := tcpMicroResource(t, m, env.Variant, warm, 1000)
	if err != nil {
		raw.Valid, raw.Invalid = false, err.Error()
		return raw, nil
	}
	raw.BOP, raw.AllocsOp = b, a
	raw.Valid = true
	return raw, nil
}

// TestCodec1025TCPMicroHarness — самопроверка оснастки: round-trip каждого
// выбранного case через net.Pipe и различие wire bytes base/cand.
func TestCodec1025TCPMicroHarness(t *testing.T) {
	cases := []string{
		"T1025-TCPmicro-AE-request-cold-success", "T1025-TCPmicro-AE-request-warm-success",
		"T1025-TCPmicro-AE-reply-cold-success", "T1025-TCPmicro-AE-reply-warm-success",
		"T1025-TCPmicro-Vote-request-cold-success", "T1025-TCPmicro-Vote-reply-cold-success",
		"T1025-TCPmicro-PreVote-request-cold-success", "T1025-TCPmicro-PreVote-reply-cold-success",
		"T1025-TCPmicro-Timeout-request-cold-success", "T1025-TCPmicro-Timeout-reply-cold-success",
		"T1025-TCPmicro-Install-request-cold-success", "T1025-TCPmicro-Install-reply-cold-success",
	}
	for _, caseID := range cases {
		m, err := tcpMicroMsgFor(caseID)
		if err != nil {
			t.Fatalf("%s: %v", caseID, err)
		}
		baseBytes := tcpMicroBytes(t, m, "base")
		candBytes := tcpMicroBytes(t, m, "cand")
		if baseBytes == 0 || candBytes == 0 {
			t.Fatalf("%s: empty wire", caseID)
		}
		if baseBytes == candBytes {
			t.Fatalf("%s: gob and rrpc wire sizes coincide (%d)", caseID, baseBytes)
		}
		t.Logf("%s: base bytes=%d cand bytes=%d", caseID, baseBytes, candBytes)
	}
}

// tcpMicroBytes — один round-trip и возврат числа wire bytes направления.
func tcpMicroBytes(t *testing.T, m *tcpMicroMsg, variant string) int {
	t.Helper()
	s := newTCPMicroStream(t, m, variant)
	errCh := make(chan error, 1)
	go func() { errCh <- s.recv() }()
	if err := s.send(); err != nil {
		t.Fatalf("%s: send: %v", m.CaseID, err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("%s: recv: %v", m.CaseID, err)
	}
	n := s.cw.count
	s.close()
	return n
}
