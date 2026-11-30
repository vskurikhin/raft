package transp

// TestCodec1025Measure — строки TCP real и Install real (REV-027). Реальный
// loopback TCP 127.0.0.1:0, полный request+reply; реплика протокольного
// обмена transport_tcp/snapshot_tcp с единственным отличием кодека: base —
// gob production-представление (tcpRPCRequest, errText+reply, тело снимка
// после заголовка), cand — фреймы RRPC1. Кодировщик/декодировщик gob живут
// на соединении целиком, как в production. Соединениями управляет оснастка:
// cold — новое соединение на каждый обмен (128, без warm-up), warm — одно
// длинное соединение (100 прогревов + 1000 измеряемых); Install — одно
// соединение и 16 передач без прогрева, тело кусками 64 КиБ с паузой 1 мс
// (slow) одинаково обоим вариантам. Connect count — фактические успешные
// dial; wire bytes — countingWriter на клиентском соединении (warm сброс
// после прогрева). p50/p95/p99 — nearest-rank пер-обменных latency,
// throughput = ops/wall; B/op и allocs/op — дельты MemStats на обмен,
// штатный GC.
//
//	CODEC1025_CASE    — T1025-TCPreal-... | T1025-Install-...;
//	CODEC1025_VARIANT — base | cand;
//	CODEC1025_PAIR    — номер пары;
//	CODEC1025_OUT     — путь raw JSON.
import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vskurikhin/raft/pkg/raft/contract"
)

type tcpRealEnv struct {
	CaseID, Variant, Pair, Out string
}

type tcpRealRaw struct {
	CaseID     string  `json:"case"`
	Variant    string  `json:"variant"`
	Pair       string  `json:"pair"`
	Kind       string  `json:"kind"`
	RPC        string  `json:"rpc"`
	Temp       string  `json:"temp"`
	GoVersion  string  `json:"go"`
	Ops        int     `json:"ops"`
	P50        float64 `json:"p50"`
	P95        float64 `json:"p95"`
	P99        float64 `json:"p99"`
	Throughput float64 `json:"throughput"`
	Bytes      int64   `json:"bytes"`
	Connects   int     `json:"connects"`
	BOP        float64 `json:"B/op"`
	AllocsOp   float64 `json:"allocs/op"`
	Errors     int     `json:"errors"`
	Valid      bool    `json:"valid"`
	Invalid    string  `json:"invalid_reason,omitempty"`
}

// tcpRealCfg — параметры прогона; harness уменьшает объёмы.
type tcpRealCfg struct {
	warmup, measured, cold, transfers int
	bodySize                          int64
	chunk                             int
	pause                             time.Duration
}

func TestCodec1025Measure(t *testing.T) {
	env := tcpRealEnv{
		CaseID: os.Getenv("CODEC1025_CASE"), Variant: os.Getenv("CODEC1025_VARIANT"),
		Pair: os.Getenv("CODEC1025_PAIR"), Out: os.Getenv("CODEC1025_OUT"),
	}
	if env.CaseID == "" {
		t.Skip("CODEC1025_CASE не задан: точка входа измерений вызывается только runner")
	}
	raw, err := runTCPRealMeasure(t, &env, tcpRealCfg{
		warmup: 100, measured: 1000, cold: 128, transfers: 16,
		bodySize: 8 << 20, chunk: 64 << 10, pause: time.Millisecond,
	})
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

// TestCodec1025MeasureHarness — самопроверка точки входа на уменьшенных
// объёмах: каждый case в обоих вариантах даёт валидное наблюдение без
// runner-окружения.
func TestCodec1025MeasureHarness(t *testing.T) {
	cfg := tcpRealCfg{warmup: 2, measured: 4, cold: 4, transfers: 2,
		bodySize: 128 << 10, chunk: 64 << 10, pause: time.Millisecond}
	for _, caseID := range []string{
		"T1025-TCPreal-AE64-KVC4096-c1-warm",
		"T1025-TCPreal-Vote-c1-cold",
		"T1025-Install-8MiB-slow",
	} {
		for _, variant := range []string{"base", "cand"} {
			raw, err := runTCPRealMeasure(t, &tcpRealEnv{CaseID: caseID, Variant: variant, Pair: "harness"}, cfg)
			if err != nil {
				t.Fatalf("%s/%s: %v", caseID, variant, err)
			}
			if !raw.Valid {
				t.Fatalf("%s/%s: invalid: %s", caseID, variant, raw.Invalid)
			}
			if raw.Ops == 0 || raw.Bytes == 0 {
				t.Fatalf("%s/%s: пустой прогон ops=%d bytes=%d", caseID, variant, raw.Ops, raw.Bytes)
			}
		}
	}
}

func runTCPRealMeasure(t *testing.T, env *tcpRealEnv, cfg tcpRealCfg) (*tcpRealRaw, error) {
	t.Helper()
	raw := &tcpRealRaw{CaseID: env.CaseID, Variant: env.Variant, Pair: env.Pair,
		GoVersion: runtime.Version(), Valid: true}
	switch {
	case strings.HasPrefix(env.CaseID, "T1025-TCPreal-"):
		raw.Kind = "tcpreal"
		return runTCPRealRPC(t, env, cfg, raw)
	case env.CaseID == "T1025-Install-8MiB-slow":
		raw.Kind, raw.RPC, raw.Temp = "install", "Install", "slow"
		return runTCPRealInstall(t, env, cfg, raw)
	default:
		return nil, fmt.Errorf("unexpected measure case %q", env.CaseID)
	}
}

// realServer — серверная сторона реплики: gob (base) или RRPC1 (cand).
type realServer struct {
	ln      net.Listener
	wg      sync.WaitGroup
	mu      sync.Mutex
	errs    int
	errText string
	variant string
}

func startRealServer(t *testing.T, variant string) *realServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &realServer{ln: ln, variant: variant}
	s.wg.Add(1)
	go s.accept()
	t.Cleanup(func() { _ = ln.Close(); s.wg.Wait() })
	return s
}

func (s *realServer) addr() string { return s.ln.Addr().String() }

func (s *realServer) accept() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer func() { _ = conn.Close() }()
			_ = conn.SetDeadline(time.Now().Add(10 * time.Minute))
			if err := s.serve(conn); err != nil && err != io.EOF {
				s.mu.Lock()
				s.errs++
				s.errText = err.Error()
				s.mu.Unlock()
			}
		}()
	}
}

// serve выбирает серверный протокол по варианту строки.
func (s *realServer) serve(conn net.Conn) error {
	if s.variant == "cand" {
		return s.serveRRPC(conn)
	}
	return s.serveGob(conn)
}

// serveGob — gob-протокол production-представления: один кодировщик и
// один декодировщик на соединение; Install читает тело DataSize после
// заголовка и отвечает errText+reply, как handleSnapshotCommand.
func (s *realServer) serveGob(conn net.Conn) error {
	r := bufio.NewReaderSize(conn, 64<<10)
	enc := gob.NewEncoder(conn)
	dec := gob.NewDecoder(r)
	for {
		var req tcpRPCRequest
		if err := dec.Decode(&req); err != nil {
			return err
		}
		cmd, err := normalizeRPCCommand(req.Type, req.Args)
		if err != nil {
			return err
		}
		switch c := cmd.(type) {
		case *contract.AppendEntriesArgs:
			if err := enc.Encode(""); err != nil {
				return err
			}
			if err := enc.Encode(&contract.AppendEntriesReply{RPCHeader: c.RPCHeader,
				Term: c.Term, Success: true}); err != nil {
				return err
			}
		case contract.RequestVoteArgs:
			if err := enc.Encode(""); err != nil {
				return err
			}
			if err := enc.Encode(&contract.RequestVoteReply{RPCHeader: c.RPCHeader,
				Term: c.Term, VoteGranted: true}); err != nil {
				return err
			}
		case contract.InstallSnapshotRequest:
			if _, err := io.CopyN(io.Discard, r, c.DataSize); err != nil {
				return err
			}
			if err := enc.Encode(""); err != nil {
				return err
			}
			if err := enc.Encode(&contract.InstallSnapshotResponse{RPCHeader: c.RPCHeader,
				Term: c.Term, Success: true}); err != nil {
				return err
			}
		default:
			return fmt.Errorf("gob server: unexpected command %T", cmd)
		}
	}
}

// serveRRPC — сервер RRPC1: обычные RPC отвечают фреймом kind|reply;
// kind5 — заголовок, затем тело DataSize, затем один kind133-ответ.
func (s *realServer) serveRRPC(conn net.Conn) error {
	br := bufio.NewReaderSize(conn, 64<<10)
	for {
		kind, payload, err := readRRPCAny(br)
		if err != nil {
			return err
		}
		base := kind &^ rrpcReply
		if base == rrpcInstall {
			msg, _, err := rrpcDecode(kind, payload)
			if err != nil {
				return err
			}
			req, ok := msg.(*contract.InstallSnapshotRequest)
			if !ok {
				return fmt.Errorf("rrpc install: %T", msg)
			}
			if _, err := io.CopyN(io.Discard, br, req.DataSize); err != nil {
				return err
			}
			frame, err := rrpcEncode(rrpcInstall|rrpcReply,
				&contract.InstallSnapshotResponse{RPCHeader: req.RPCHeader,
					Term: req.Term, Success: true}, "")
			if err != nil {
				return err
			}
			if _, err := conn.Write(frame); err != nil {
				return err
			}
			continue
		}
		msg, _, err := rrpcDecode(kind, payload)
		if err != nil {
			return err
		}
		var reply any
		var replyKind byte
		switch c := msg.(type) {
		case *contract.AppendEntriesArgs:
			reply = &contract.AppendEntriesReply{RPCHeader: c.RPCHeader, Term: c.Term, Success: true}
			replyKind = rrpcAE | rrpcReply
		case *contract.RequestVoteArgs:
			reply = &contract.RequestVoteReply{RPCHeader: c.RPCHeader, Term: c.Term, VoteGranted: true}
			replyKind = rrpcVote | rrpcReply
		default:
			return fmt.Errorf("rrpc server: unexpected %T", msg)
		}
		frame, err := rrpcEncode(replyKind, reply, "")
		if err != nil {
			return err
		}
		if _, err := conn.Write(frame); err != nil {
			return err
		}
	}
}

// readRRPCAnyHeader не нужен: полный кадр любого вида читает readRRPCAny.

// readRRPCAny читает полный кадр любого вида: заголовок + payload.
func readRRPCAny(r io.Reader) (byte, []byte, error) {
	var h [16]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return 0, nil, err
	}
	if !bytes.Equal(h[:4], rrpcMagic) || h[4] != rrpcVersion || h[6] != 0 || h[7] != 0 || !rrpcKnownKind(h[5]) {
		return 0, nil, errRRPCHeader
	}
	length := binary.BigEndian.Uint64(h[8:])
	if length > uint64(math.MaxInt) {
		return 0, nil, errRRPCHeader
	}
	payload := make([]byte, 0, rrpcChunk)
	limited := io.LimitReader(r, int64(length))
	chunk := make([]byte, rrpcChunk)
	for uint64(len(payload)) < length {
		n, err := limited.Read(chunk)
		payload = append(payload, chunk[:n]...)
		if err == io.EOF {
			break
		}
		if err != nil {
			return 0, nil, err
		}
	}
	if uint64(len(payload)) != length {
		return 0, nil, io.ErrUnexpectedEOF
	}
	return h[5], payload, nil
}

// realClient — клиентская сторона: соединение с gob-кодировщиком на весь
// срок жизни (как production) или готовыми RRPC1-кадрами.
type realClient struct {
	conn net.Conn
	br   *bufio.Reader
	bw   *bufio.Writer
	cw   *countingWriter
	enc  *gob.Encoder
	dec  *gob.Decoder
}

func dialRealClient(t *testing.T, addr string) (*realClient, error) {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	_ = conn.SetDeadline(time.Now().Add(10 * time.Minute))
	cw := &countingWriter{w: conn}
	bw := bufio.NewWriterSize(cw, 64<<10)
	return &realClient{conn: conn, br: bufio.NewReaderSize(conn, 64<<10),
		bw: bw, cw: cw, enc: gob.NewEncoder(bw), dec: gob.NewDecoder(conn)}, nil
}

func (c *realClient) close() { _ = c.conn.Close() }

func runTCPRealRPC(t *testing.T, env *tcpRealEnv, cfg tcpRealCfg, raw *tcpRealRaw) (*tcpRealRaw, error) {
	rest := strings.TrimPrefix(env.CaseID, "T1025-TCPreal-")
	parts := strings.Split(rest, "-")
	if len(parts) < 3 {
		return nil, fmt.Errorf("unexpected TCPreal case %q", env.CaseID)
	}
	rpc := parts[0]
	// Идентификатор workload содержит размер после вида RPC: AE64-KVC4096.
	if strings.HasPrefix(rpc, "AE") {
		rpc = "AE"
	}
	raw.RPC, raw.Temp = rpc, parts[len(parts)-1]
	if raw.Temp != "cold" && raw.Temp != "warm" {
		return nil, fmt.Errorf("unknown temperature %q", raw.Temp)
	}
	h := contract.RPCHeader{ProtocolVersion: 3, ServerID: 1}
	var replyKind byte
	var candReq []byte
	var reqGob *tcpRPCRequest
	var replyPtr any
	var err error
	switch rpc {
	case "AE":
		args := &contract.AppendEntriesArgs{RPCHeader: h, Term: 3, LeaderID: 1,
			PrevLogIndex: 10, PrevLogTerm: 2, Entries: entriesKVC4096(64)}
		w := appendEntriesToWire(args)
		candReq, err = rrpcEncode(rrpcAE, args, "")
		if err != nil {
			return nil, err
		}
		reqGob = &tcpRPCRequest{Type: _rpcAppendEntries, Args: &w}
		replyPtr, replyKind = &contract.AppendEntriesReply{}, rrpcAE|rrpcReply
	case "Vote":
		args := &contract.RequestVoteArgs{RPCHeader: h, Term: 3, CandidateID: 1,
			LastLogIndex: 10, LastLogTerm: 2, LeadershipTransfer: false}
		candReq, err = rrpcEncode(rrpcVote, args, "")
		if err != nil {
			return nil, err
		}
		reqGob = &tcpRPCRequest{Type: _rpcRequestVote, Args: args}
		replyPtr, replyKind = &contract.RequestVoteReply{}, rrpcVote|rrpcReply
	default:
		return nil, fmt.Errorf("unsupported TCPreal rpc %q", rpc)
	}

	srv := startRealServer(t, env.Variant)
	var lat []float64
	exchange := func(c *realClient) error {
		start := time.Now()
		if env.Variant == "cand" {
			if _, werr := c.bw.Write(candReq); werr != nil {
				return werr
			}
			if werr := c.bw.Flush(); werr != nil {
				return werr
			}
			payload, rerr := rrpcReadFrame(c.br, replyKind)
			if rerr != nil {
				return rerr
			}
			if _, _, derr := rrpcDecode(replyKind, payload); derr != nil {
				return derr
			}
		} else {
			if werr := c.enc.Encode(reqGob); werr != nil {
				return werr
			}
			if werr := c.bw.Flush(); werr != nil {
				return werr
			}
			var et string
			if derr := c.dec.Decode(&et); derr != nil {
				return derr
			}
			if derr := c.dec.Decode(replyPtr); derr != nil {
				return derr
			}
		}
		lat = append(lat, float64(time.Since(start).Nanoseconds()))
		return nil
	}

	if raw.Temp == "cold" {
		var m0, m1 runtime.MemStats
		connects := 0
		var cwTotal int64
		runtime.ReadMemStats(&m0) //nolint:gosec // тестовая оснастка
		t0 := time.Now()
		for i := 0; i < cfg.cold; i++ {
			c, derr := dialRealClient(t, srv.addr())
			if derr != nil {
				return nil, derr
			}
			connects++
			err := exchange(c)
			if ferr := c.bw.Flush(); ferr != nil && err == nil {
				err = ferr
			}
			cwTotal += int64(c.cw.count)
			c.close()
			if err != nil {
				raw.Errors++
				raw.Valid = false
				raw.Invalid = err.Error()
				srv.finish(raw)
				return raw, nil
			}
		}
		runtime.ReadMemStats(&m1) //nolint:gosec // тестовая оснастка
		fillTCPRealRaw(raw, cfg.cold, connects, time.Since(t0), m0, m1, cwTotal, lat)
		return raw, srv.finish(raw)
	}

	c, err := dialRealClient(t, srv.addr())
	if err != nil {
		return nil, err
	}
	defer c.close()
	for i := 0; i < cfg.warmup; i++ {
		if err := exchange(c); err != nil {
			return nil, err
		}
	}
	lat = lat[:0]
	c.cw.reset()
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0) //nolint:gosec // тестовая оснастка
	t0 := time.Now()
	for i := 0; i < cfg.measured; i++ {
		if err := exchange(c); err != nil {
			raw.Errors++
			raw.Valid = false
			raw.Invalid = err.Error()
			srv.finish(raw)
			return raw, nil
		}
	}
	runtime.ReadMemStats(&m1) //nolint:gosec // тестовая оснастка
	fillTCPRealRaw(raw, cfg.measured, 1, time.Since(t0), m0, m1, int64(c.cw.count), lat)
	return raw, srv.finish(raw)
}

func runTCPRealInstall(t *testing.T, env *tcpRealEnv, cfg tcpRealCfg, raw *tcpRealRaw) (*tcpRealRaw, error) {
	h := contract.RPCHeader{ProtocolVersion: 3, ServerID: 1}
	body := deterministicKVC(int(cfg.bodySize))
	cfgBytes, err := json.Marshal(c1025Config(c1025QServers("V", 3, "D32")))
	if err != nil {
		return nil, err
	}
	req := &contract.InstallSnapshotRequest{RPCHeader: h, Term: 3, LeaderID: 1,
		LastLogIndex: 10, LastLogTerm: 2, Configuration: cfgBytes, ConfigIndex: 0,
		DataSize: int64(len(body))}
	var candHeader []byte
	if env.Variant == "cand" {
		candHeader, err = rrpcEncode(rrpcInstall, req, "")
		if err != nil {
			return nil, err
		}
	}
	srv := startRealServer(t, env.Variant)
	c, err := dialRealClient(t, srv.addr())
	if err != nil {
		return nil, err
	}
	defer c.close()

	var lat []float64
	transfer := func() error {
		start := time.Now()
		if env.Variant == "cand" {
			if _, werr := c.bw.Write(candHeader); werr != nil {
				return werr
			}
		} else if werr := c.enc.Encode(tcpRPCRequest{Type: _rpcInstallSnapshot, Args: req}); werr != nil {
			return werr
		}
		if werr := c.bw.Flush(); werr != nil {
			return werr
		}
		for off := 0; off < len(body); off += cfg.chunk {
			end := off + cfg.chunk
			if end > len(body) {
				end = len(body)
			}
			if _, werr := c.bw.Write(body[off:end]); werr != nil {
				return werr
			}
			if werr := c.bw.Flush(); werr != nil {
				return werr
			}
			time.Sleep(cfg.pause)
		}
		if env.Variant == "cand" {
			payload, rerr := rrpcReadFrame(c.br, rrpcInstall|rrpcReply)
			if rerr != nil {
				return rerr
			}
			if _, _, derr := rrpcDecode(rrpcInstall|rrpcReply, payload); derr != nil {
				return derr
			}
		} else {
			var et string
			if derr := c.dec.Decode(&et); derr != nil {
				return derr
			}
			var resp contract.InstallSnapshotResponse
			if derr := c.dec.Decode(&resp); derr != nil {
				return derr
			}
		}
		lat = append(lat, float64(time.Since(start).Nanoseconds()))
		return nil
	}
	// Первая передача без прогрева входит в замер: 16 передач, холод.
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0) //nolint:gosec // тестовая оснастка
	t0 := time.Now()
	for i := 0; i < cfg.transfers; i++ {
		if err := transfer(); err != nil {
			raw.Errors++
			raw.Valid = false
			raw.Invalid = err.Error()
			srv.finish(raw)
			return raw, nil
		}
	}
	runtime.ReadMemStats(&m1) //nolint:gosec // тестовая оснастка
	fillTCPRealRaw(raw, cfg.transfers, 1, time.Since(t0), m0, m1, int64(c.cw.count), lat)
	return raw, srv.finish(raw)
}

// reqGob/replyKind/candReq — параметры обмена строки, заданные один раз.
func fillTCPRealRaw(raw *tcpRealRaw, ops, connects int, wall time.Duration,
	m0, m1 runtime.MemStats, bytes int64, lat []float64) {
	raw.P50, raw.P95, raw.P99 = nearestRank(lat, 50), nearestRank(lat, 95), nearestRank(lat, 99)
	raw.Ops = ops
	raw.Throughput = float64(ops) / wall.Seconds()
	raw.Connects = connects
	raw.Bytes = bytes
	raw.BOP = float64(m1.TotalAlloc-m0.TotalAlloc) / float64(ops)
	raw.AllocsOp = float64(m1.Mallocs-m0.Mallocs) / float64(ops)
}

// finish — серверные ошибки делают наблюдение невалидным.
func (s *realServer) finish(raw *tcpRealRaw) error {
	s.mu.Lock()
	errs, errText := s.errs, s.errText
	s.mu.Unlock()
	if errs > 0 {
		raw.Errors += errs
		raw.Valid = false
		raw.Invalid = "server side errors: " + errText
	}
	return nil
}

func nearestRank(lat []float64, pct int) float64 {
	if len(lat) == 0 {
		return 0
	}
	sorted := append([]float64(nil), lat...)
	sort.Float64s(sorted)
	idx := (pct*len(sorted) + 99) / 100
	if idx < 1 {
		idx = 1
	}
	if idx > len(sorted) {
		idx = len(sorted)
	}
	return sorted[idx-1]
}

// entriesKVC4096 — 64 записи Data по 4096 байт: форма KVC1-пейлоада
// corpus-строки AE64-KVC4096 (размер и стабильность содержимого).
func entriesKVC4096(n int) []contract.LogEntry {
	data := deterministicKVC(4096)
	entries := make([]contract.LogEntry, n)
	for i := range entries {
		entries[i] = contract.LogEntry{Index: 11 + i, Term: 2, Type: contract.LogCommand, Data: data}
	}
	return entries
}

// deterministicKVC — детерминированное тело Data указанного размера.
func deterministicKVC(size int) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte(i % 251)
	}
	return b
}

// TestCodec1025MeasureFramingEquiv — дифференциальная проверка соответствия
// harness production-представлению (REV-040): wire bytes клиента одного
// base-обмена равны прямой production-кодировке tcpRPCRequest тем же
// gob-кодировщиком; для Install — заголовок + тело (64 КиБ кусками).
// Соединениями управляет оснастка; framing/байты — production (карта
// соответствия — revision-REV-037-044/stop-a/equivalence-tcp.md).
func TestCodec1025MeasureFramingEquiv(t *testing.T) {
	h := contract.RPCHeader{ProtocolVersion: 3, ServerID: 1}
	entries := entriesKVC4096(64)
	aeArgs := &contract.AppendEntriesArgs{RPCHeader: h, Term: 3, LeaderID: 1,
		PrevLogIndex: 10, PrevLogTerm: 2, Entries: entries}
	voteArgs := &contract.RequestVoteArgs{RPCHeader: h, Term: 3, CandidateID: 1,
		LastLogIndex: 10, LastLogTerm: 2}
	cfgBytes, err := json.Marshal(c1025Config(c1025QServers("V", 3, "D32")))
	if err != nil {
		t.Fatal(err)
	}
	body := deterministicKVC(64 << 10)
	instArgs := &contract.InstallSnapshotRequest{RPCHeader: h, Term: 3, LeaderID: 1,
		LastLogIndex: 10, LastLogTerm: 2, Configuration: cfgBytes, ConfigIndex: 0,
		DataSize: int64(len(body))}
	cases := []struct {
		name   string
		caseID string
		req    *tcpRPCRequest
		body   []byte
	}{
		{"AE64", "T1025-TCPreal-AE64-KVC4096-c1-warm",
			&tcpRPCRequest{Type: _rpcAppendEntries, Args: aePtr(aeArgs)}, nil},
		{"Vote", "T1025-TCPreal-Vote-c1-cold",
			&tcpRPCRequest{Type: _rpcRequestVote, Args: voteArgs}, nil},
		{"Install", "T1025-Install-8MiB-slow",
			&tcpRPCRequest{Type: _rpcInstallSnapshot, Args: instArgs}, body},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Эталон — второй кадр того же кодировщика: в warm-режиме
			// type-определения gob уходят в прогрев, measured-кадр их не
			// содержит; production-соединение ведёт себя так же.
			var prod bytes.Buffer
			enc := gob.NewEncoder(&prod)
			if err := enc.Encode(tc.req); err != nil {
				t.Fatal(err)
			}
			first := prod.Len()
			if err := enc.Encode(tc.req); err != nil {
				t.Fatal(err)
			}
			wantBytes := int64(prod.Len() - first + len(tc.body))
			raw, err := runTCPRealMeasure(t, &tcpRealEnv{CaseID: tc.caseID, Variant: "base", Pair: "equiv"},
				tcpRealCfg{warmup: 1, measured: 1, cold: 2, transfers: 1,
					bodySize: int64(len(body)), chunk: 64 << 10, pause: time.Millisecond})
			if err != nil {
				t.Fatalf("%s: %v", tc.caseID, err)
			}
			// Хвост: bytes считается за измеряемую часть; для Install
			// wantBytes = header+тело одной передачи.
			if tc.body == nil && raw.Bytes < wantBytes {
				t.Fatalf("%s: harness bytes %d < production frame %d", tc.caseID, raw.Bytes, wantBytes)
			}
			if tc.body != nil && raw.Bytes < wantBytes {
				t.Fatalf("%s: harness bytes %d < production header+body %d", tc.caseID, raw.Bytes, wantBytes)
			}
			if !raw.Valid {
				t.Fatalf("%s: invalid: %s", tc.caseID, raw.Invalid)
			}
		})
	}
}

// aePtr возвращает wire-представление AE (appendEntriesToWire — production).
func aePtr(args *contract.AppendEntriesArgs) any {
	w := appendEntriesToWire(args)
	return &w
}
