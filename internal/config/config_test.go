package config

import (
	"bytes"
	"flag"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/vskurikhin/raft"
)

func TestParsePeerAddress(t *testing.T) {
	// with rpc:// prefix
	addr := parsePeerAddress("rpc://127.0.0.1:9990")
	if addr.Network() != "tcp" {
		t.Errorf("parsePeerAddress('rpc://...') network = %s, want tcp", addr.Network())
	}
	if addr.String() != "127.0.0.1:9990" {
		t.Errorf("parsePeerAddress('rpc://...') addr = %s, want 127.0.0.1:9990", addr.String())
	}

	// without prefix (backward compatibility)
	addr2 := parsePeerAddress("127.0.0.1:9991")
	if addr2.Network() != "tcp" {
		t.Errorf("parsePeerAddress('host:port') network = %s, want tcp", addr2.Network())
	}
	if addr2.String() != "127.0.0.1:9991" {
		t.Errorf("parsePeerAddress('host:port') addr = %s, want 127.0.0.1:9991", addr2.String())
	}
}

func TestAddrAppendWithPrefix(t *testing.T) {
	peers := make(map[int]net.Addr)
	peers = addrAppend(peers, 0, "rpc://127.0.0.1:9990")
	if len(peers) != 1 {
		t.Fatalf("len = %d, want 1", len(peers))
	}
	if peers[0].String() != "127.0.0.1:9990" {
		t.Errorf("peers[0] = %s, want 127.0.0.1:9990", peers[0].String())
	}
}

func TestAddrAppendWithoutPrefix(t *testing.T) {
	peers := make(map[int]net.Addr)
	peers = addrAppend(peers, 1, "127.0.0.1:9991")
	if len(peers) != 1 {
		t.Fatalf("len = %d, want 1", len(peers))
	}
	if peers[1].String() != "127.0.0.1:9991" {
		t.Errorf("peers[1] = %s, want 127.0.0.1:9991", peers[1].String())
	}
}

func TestAddrAppendTrimmed(t *testing.T) {
	peers := make(map[int]net.Addr)
	peers = addrAppend(peers, 0, "  rpc://127.0.0.1:9990  ")
	if len(peers) != 1 {
		t.Fatalf("len = %d, want 1", len(peers))
	}
	if peers[0].String() != "127.0.0.1:9990" {
		t.Errorf("peers[0] = %s, want 127.0.0.1:9990", peers[0].String())
	}
}

func TestParsePeers(t *testing.T) {
	peers := make(map[int]net.Addr)
	peers = parsePeers(peers, "0=127.0.0.1:9990,1=127.0.0.1:9991")
	if len(peers) != 2 {
		t.Fatalf("len = %d, want 2", len(peers))
	}
	if peers[0].String() != "127.0.0.1:9990" {
		t.Errorf("peers[0] = %s, want 127.0.0.1:9990", peers[0].String())
	}
	if peers[1].String() != "127.0.0.1:9991" {
		t.Errorf("peers[1] = %s, want 127.0.0.1:9991", peers[1].String())
	}
}

func TestParsePeersSingle(t *testing.T) {
	peers := make(map[int]net.Addr)
	peers = parsePeers(peers, "0=127.0.0.1:9990")
	if len(peers) != 1 {
		t.Fatalf("len = %d, want 1", len(peers))
	}
	if peers[0].String() != "127.0.0.1:9990" {
		t.Errorf("peers[0] = %s, want 127.0.0.1:9990", peers[0].String())
	}
}

func TestParseFlags(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{"raft", "-rpc-addr", ":9999", "-number", "0", "-peers", "1=127.0.0.1:9991"}

	v := ParseFlags()
	if v.Number != 0 {
		t.Errorf("RequestRate = %d, want 0", v.Number)
	}
	if v.RPCAddress.String() != ":9999" &&
		v.RPCAddress.String() != "0.0.0.0:9999" &&
		v.RPCAddress.String() != "[::]:9999" {
		t.Errorf("Address = %s, want :9999, 0.0.0.0:9999, or [::]:9999", v.RPCAddress.String())
	}
	if len(v.Peers) != 1 {
		t.Errorf("len(Peers) = %d, want 1", len(v.Peers))
	}
	if v.Peers[1].String() != "127.0.0.1:9991" {
		t.Errorf("Peers[1] = %s, want 127.0.0.1:9991", v.Peers[1].String())
	}
}

func TestParseFlagsNoPeers(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{"raft", "-rpc-addr", ":9990", "-number", "1"}

	v := ParseFlags()
	if v.Number != 1 {
		t.Errorf("RequestRate = %d, want 1", v.Number)
	}
	if v.RPCAddress.String() != ":9990" &&
		v.RPCAddress.String() != "0.0.0.0:9990" &&
		v.RPCAddress.String() != "[::]:9990" {
		t.Errorf("Address = %s, want :9990, 0.0.0.0:9990, or [::]:9990", v.RPCAddress.String())
	}
	if len(v.Peers) != 0 {
		t.Errorf("len(Peers) = %d, want 0", len(v.Peers))
	}
}

func TestParseFlagsDefaultAddr(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{"raft", "-number", "2"}

	v := ParseFlags()
	if v.Number != 2 {
		t.Errorf("RequestRate = %d, want 2", v.Number)
	}
	if v.RPCAddress.String() != ":9990" &&
		v.RPCAddress.String() != "0.0.0.0:9990" &&
		v.RPCAddress.String() != "[::]:9990" {
		t.Errorf("Address = %s, want :9990", v.RPCAddress.String())
	}
}

// TestParseFlagsStatsOutputFalse проверяет, что -stats-output=false
// отключает вывод статистики и сохраняет заданный уровень трассировки.
func TestParseFlagsStatsOutputFalse(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{"raft", "-number", "1", "-stats-output=false", "-trace-log-level=5"}

	v := ParseFlags()
	if v.StatsOutput {
		t.Errorf("StatsOutput = true, want false (явное отключение)")
	}
	if v.TraceLogLevel != 5 {
		t.Errorf("TraceLogLevel = %d, want 5 (настройки независимы)", v.TraceLogLevel)
	}
}

// TestParseFlagsStatsOutputDefaultFalse проверяет, что по умолчанию
// вывод статистики отключён.
func TestParseFlagsStatsOutputDefaultFalse(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{"raft", "-number", "1"}

	v := ParseFlags()
	if v.StatsOutput {
		t.Errorf("StatsOutput = true, want default false")
	}
}

// TestParseFlagsStatsOutputTrue проверяет, что -stats-output=true
// включает вывод статистики.
func TestParseFlagsStatsOutputTrue(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{"raft", "-number", "1", "-stats-output=true"}

	v := ParseFlags()
	if !v.StatsOutput {
		t.Errorf("StatsOutput = false, want true (явное включение)")
	}
}

// TestAddStatsOutputFlagRejectsInvalidValue проверяет, что при разборе
// флага -stats-output недопустимое значение вызывает ошибку.
func TestAddStatsOutputFlagRejectsInvalidValue(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	_ = addStatsOutputFlag(fs)

	err := fs.Parse([]string{"-stats-output=maybe"})
	if err == nil {
		t.Fatal("ожидалась ошибка парсера для небулева значения")
	}
	if !strings.Contains(err.Error(), "invalid boolean value") {
		t.Errorf("ошибка парсера = %q, want стандартное сообщение о небулевом значении", err)
	}
}

// TestParseFlagsTraceLogDefaults — проверка значений по умолчанию для
// флагов трассировки.
func TestParseFlagsTraceLogDefaults(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{"raft", "-number", "1"}

	v := ParseFlags()
	if v.TraceLogLevel != 1 {
		t.Errorf("TraceLogLevel = %d, want default 1", v.TraceLogLevel)
	}
	if v.TraceCMLogFile != "" {
		t.Errorf("TraceCMLogFile = %q, want default empty", v.TraceCMLogFile)
	}
	if v.TraceKVLogFile != "" {
		t.Errorf("TraceKVLogFile = %q, want default empty", v.TraceKVLogFile)
	}
}

// TestParseFlagsNodeDefaults — проверка значений по умолчанию для четырёх флагов узла.
func TestParseFlagsNodeDefaults(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{"raft", "-number", "1"}

	v := ParseFlags()

	cases := []struct {
		name string
		got  any
		want any
	}{
		{"tcp-rpc-timeout", v.TCPRPCTimeout, raft.TCPRPCTimeout},
		{"max-pool", v.MaxPool, DefaultMaxPool},
		{"snapshot-interval", v.SnapshotInterval, raft.DefaultSnapshotInterval},
		{"snapshot-threshold", v.SnapshotThreshold, raft.DefaultSnapshotThreshold},
	}
	for _, tc := range cases {
		if tc.got != tc.want {
			t.Errorf("%s = %v, want default %v", tc.name, tc.got, tc.want)
		}
	}
}

func TestParseFlagsTraceLog(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{
		"raft", "-number", "1",
		"--trace-log-level", "16",
		"--trace-cm-log-file", "/tmp/raft-trace-cm.log",
		"--trace-kv-log-file", "/tmp/raft-trace-kv.log",
	}

	v := ParseFlags()
	if v.TraceLogLevel != 16 {
		t.Errorf("TraceLogLevel = %d, want 16", v.TraceLogLevel)
	}
	if v.TraceCMLogFile != "/tmp/raft-trace-cm.log" {
		t.Errorf("TraceCMLogFile = %q, want /tmp/raft-trace-cm.log", v.TraceCMLogFile)
	}
	if v.TraceKVLogFile != "/tmp/raft-trace-kv.log" {
		t.Errorf("TraceKVLogFile = %q, want /tmp/raft-trace-kv.log", v.TraceKVLogFile)
	}
}

func TestParseFlagsDataDir(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{"raft", "-number", "0", "--data-dir", "/tmp/raft-data-test"}

	v := ParseFlags()
	if v.Number != 0 {
		t.Errorf("Number = %d, want 0", v.Number)
	}
	if v.DataDir != "/tmp/raft-data-test" {
		t.Errorf("DataDir = %q, want /tmp/raft-data-test", v.DataDir)
	}
}

func TestParseFlagsDataDirDefault(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{"raft", "-number", "1"}

	v := ParseFlags()
	if v.DataDir != "" {
		t.Errorf("DataDir = %q, want default empty", v.DataDir)
	}
}

func TestValuesImplements(t *testing.T) {
	v := Values{
		RPCAddress: mustParseAddr(t, "127.0.0.1:9990"),
		Number:     0,
		Peers:      map[int]net.Addr{1: mustParseAddr(t, "127.0.0.1:9991")},
	}
	if v.Number != 0 {
		t.Errorf("RequestRate = %d, want 0", v.Number)
	}
	if v.RPCAddress.String() != "127.0.0.1:9990" {
		t.Errorf("Address = %s, want 127.0.0.1:9990", v.RPCAddress.String())
	}
	if len(v.Peers) != 1 {
		t.Errorf("len(Peers) = %d, want 1", len(v.Peers))
	}
}

func mustParseAddr(t *testing.T, s string) net.Addr {
	t.Helper()
	addr, err := net.ResolveTCPAddr("tcp", s)
	if err != nil {
		t.Fatalf("parse addr %q: %v", s, err)
	}
	return addr
}

func TestParseFlagsProfilingDefaults(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{"raft", "-number", "1"}

	v := ParseFlags()
	if v.PprofAddress != "" {
		t.Errorf("PprofAddress = %q, want default empty", v.PprofAddress)
	}
	if v.BlockProfileRate != 0 {
		t.Errorf("BlockProfileRate = %d, want default 0", v.BlockProfileRate)
	}
	if v.MutexProfileFraction != 0 {
		t.Errorf("MutexProfileFraction = %d, want default 0", v.MutexProfileFraction)
	}
}

func TestParseFlagsProfiling(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{
		"raft", "-number", "1",
		"--pprof-addr", ":6060",
		"--block-profile-rate", "1",
		"--mutex-profile-fraction", "5",
	}

	v := ParseFlags()
	if v.PprofAddress != ":6060" {
		t.Errorf("PprofAddress = %q, want :6060", v.PprofAddress)
	}
	if v.BlockProfileRate != 1 {
		t.Errorf("BlockProfileRate = %d, want 1", v.BlockProfileRate)
	}
	if v.MutexProfileFraction != 5 {
		t.Errorf("MutexProfileFraction = %d, want 5", v.MutexProfileFraction)
	}
}

func TestParseFlagsMaxPoolDefaults(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{"raft", "-number", "1"}

	v := ParseFlags()
	if v.MaxPool != DefaultMaxPool {
		t.Errorf("MaxPool = %d, want default %d", v.MaxPool, DefaultMaxPool)
	}
	if DefaultMaxPool != 16 {
		t.Errorf("DefaultMaxPool = %d, want 16", DefaultMaxPool)
	}
}

func TestParseFlagsMaxPool(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{
		"raft", "-number", "1",
		"--max-pool", "8",
	}

	v := ParseFlags()
	if v.MaxPool != 8 {
		t.Errorf("MaxPool = %d, want 8", v.MaxPool)
	}
}

// TestParseFlagsTCPRPCTimeoutDefaults проверяет, что без флага
// -tcp-rpc-timeout используется raft.TCPRPCTimeout и он равен 200 мс.
func TestParseFlagsTCPRPCTimeoutDefaults(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{"raft", "-number", "1"}

	v := ParseFlags()
	if v.TCPRPCTimeout != raft.TCPRPCTimeout {
		t.Errorf("TCPRPCTimeout = %v, want default %v", v.TCPRPCTimeout, raft.TCPRPCTimeout)
	}
	if raft.TCPRPCTimeout != 200*time.Millisecond {
		t.Errorf("raft.TCPRPCTimeout = %v, want 200ms", raft.TCPRPCTimeout)
	}
}

// TestParseFlagsTCPRPCTimeout проверяет, что значение -tcp-rpc-timeout
// сохраняется в Values.TCPRPCTimeout.
func TestParseFlagsTCPRPCTimeout(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{
		"raft", "-number", "1",
		"--tcp-rpc-timeout", "230ms",
	}

	v := ParseFlags()
	if v.TCPRPCTimeout != 230*time.Millisecond {
		t.Errorf("TCPRPCTimeout = %v, want 230ms", v.TCPRPCTimeout)
	}
}

// TestParseFlagsTCPTimeoutsDefaults сверяет три значения по умолчанию
// для TCP с константами пакета raft и проверяет допустимость их сочетания.
func TestParseFlagsTCPTimeoutsDefaults(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{"raft", "-number", "1"}

	v := ParseFlags()
	cases := []struct {
		name string
		got  time.Duration
		want time.Duration
	}{
		{"tcp-connect-timeout", v.TCPConnectTimeout, raft.ConnectionTCPRPCTimeout},
		{"tcp-rpc-timeout", v.TCPRPCTimeout, raft.TCPRPCTimeout},
		{"install-snapshot-timeout", v.InstallSnapshotTimeout, raft.InstallSnapshotTimeout},
	}
	for _, tc := range cases {
		if tc.got != tc.want {
			t.Errorf("%s = %v, want default %v", tc.name, tc.got, tc.want)
		}
	}
	if err := validateTransportTimingFlags(v.TCPConnectTimeout, v.TCPRPCTimeout, v.InstallSnapshotTimeout); err != nil {
		t.Errorf("default transport timeouts invalid: %v", err)
	}
	if err := validateElectionQuorumInvariant(v.ReelectionTimeout); err != nil {
		t.Errorf("default reelection timeout invalid: %v", err)
	}
}

// TestParseFlagsTCPConnectTimeout проверяет, что значение -tcp-connect-timeout
// сохраняется в Values.TCPConnectTimeout.
func TestParseFlagsTCPConnectTimeout(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{
		"raft", "-number", "1",
		"--tcp-connect-timeout", "180ms",
	}

	v := ParseFlags()
	if v.TCPConnectTimeout != 180*time.Millisecond {
		t.Errorf("TCPConnectTimeout = %v, want 180ms", v.TCPConnectTimeout)
	}
}

// TestParseFlagsInstallSnapshotTimeout проверяет, что значение
// -install-snapshot-timeout сохраняется в Values.InstallSnapshotTimeout.
func TestParseFlagsInstallSnapshotTimeout(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{
		"raft", "-number", "1",
		"--install-snapshot-timeout", "500ms",
	}

	v := ParseFlags()
	if v.InstallSnapshotTimeout != 500*time.Millisecond {
		t.Errorf("InstallSnapshotTimeout = %v, want 500ms", v.InstallSnapshotTimeout)
	}
}

// TestValidateTransportTimingFlags проверяет ограничения на время
// выполнения операций TCP и их сочетания. Если нарушено несколько
// требований, сообщение об ошибке должно перечислять все нарушения.
func TestValidateTransportTimingFlags(t *testing.T) {
	tests := []struct {
		name     string
		connect  time.Duration
		rpc      time.Duration
		snapshot time.Duration
		wantErr  []string // подстроки, которые обязаны присутствовать в ошибке
	}{
		{
			name:     "defaults pass",
			connect:  165 * time.Millisecond,
			rpc:      200 * time.Millisecond,
			snapshot: 310 * time.Millisecond,
		},
		{
			name:     "connect exceeds rpc",
			connect:  230 * time.Millisecond,
			rpc:      170 * time.Millisecond,
			snapshot: 310 * time.Millisecond,
			wantErr:  []string{"must not exceed -tcp-rpc-timeout", "230ms", "170ms"},
		},
		{
			name:     "snapshot below rpc",
			connect:  165 * time.Millisecond,
			rpc:      200 * time.Millisecond,
			snapshot: 100 * time.Millisecond,
			wantErr:  []string{"must be at least -tcp-rpc-timeout", "100ms", "200ms"},
		},
		{
			name:     "sum exceeds quorum window",
			connect:  165 * time.Millisecond,
			rpc:      300 * time.Millisecond,
			snapshot: 310 * time.Millisecond,
			wantErr:  []string{"must not exceed 2x raft.TCPRPCTimeout", "quorum check window", "165ms", "300ms"},
		},
		{
			name:     "both T-group violations joined",
			connect:  230 * time.Millisecond,
			rpc:      170 * time.Millisecond,
			snapshot: 100 * time.Millisecond,
			wantErr:  []string{"must not exceed -tcp-rpc-timeout", "must be at least -tcp-rpc-timeout"},
		},
		{
			name:     "rpc zero double message",
			connect:  165 * time.Millisecond,
			rpc:      0,
			snapshot: 310 * time.Millisecond,
			wantErr:  []string{"must be greater than 0", "must not exceed -tcp-rpc-timeout"},
		},
		{
			name:     "connect zero",
			connect:  0,
			rpc:      200 * time.Millisecond,
			snapshot: 310 * time.Millisecond,
			wantErr:  []string{"-tcp-connect-timeout must be greater than 0, got 0s"},
		},
		{
			name:     "fractional snapshot",
			connect:  165 * time.Millisecond,
			rpc:      200 * time.Millisecond,
			snapshot: 310*time.Millisecond + 500*time.Microsecond,
			wantErr:  []string{"-install-snapshot-timeout must be a whole number of milliseconds"},
		},
		{
			name:     "with rpc above 200 also fires",
			connect:  300 * time.Millisecond,
			rpc:      200 * time.Millisecond,
			snapshot: 310 * time.Millisecond,
			wantErr:  []string{"must not exceed -tcp-rpc-timeout", "must not exceed 2x raft.TCPRPCTimeout"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateTransportTimingFlags(tc.connect, tc.rpc, tc.snapshot)
			if len(tc.wantErr) == 0 {
				if err != nil {
					t.Fatalf("validateTransportTimingFlags(%v, %v, %v) = %v, want nil", tc.connect, tc.rpc, tc.snapshot, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("validateTransportTimingFlags(%v, %v, %v) = nil, want error", tc.connect, tc.rpc, tc.snapshot)
			}
			for _, want := range tc.wantErr {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not contain %q", err, want)
				}
			}
		})
	}
}

// TestValidateElectionQuorumInvariant проверяет, что базовый интервал
// перевыборов строго больше окна проверки кворума в 400 мс.
func TestValidateElectionQuorumInvariant(t *testing.T) {
	err := validateElectionQuorumInvariant(400 * time.Millisecond)
	if err == nil {
		t.Fatal("validateElectionQuorumInvariant(400ms) = nil, want error")
	}
	for _, want := range []string{
		"must be greater than 2x raft.TCPRPCTimeout",
		"quorum check window",
		"got 400ms vs 400ms",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if err := validateElectionQuorumInvariant(430 * time.Millisecond); err != nil {
		t.Errorf("validateElectionQuorumInvariant(430ms) = %v, want nil", err)
	}
}

// TestParseFlagsSnapshotDefaults проверяет значения параметров создания
// снимков по умолчанию.
func TestParseFlagsSnapshotDefaults(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{"raft", "-number", "1"}

	v := ParseFlags()
	if v.SnapshotInterval != raft.DefaultSnapshotInterval {
		t.Errorf("SnapshotInterval = %v, want default %v", v.SnapshotInterval, raft.DefaultSnapshotInterval)
	}
	if v.SnapshotThreshold != raft.DefaultSnapshotThreshold {
		t.Errorf("SnapshotThreshold = %d, want default %d", v.SnapshotThreshold, raft.DefaultSnapshotThreshold)
	}
	if raft.DefaultSnapshotInterval != 3*time.Second {
		t.Errorf("raft.DefaultSnapshotInterval = %v, want 3s", raft.DefaultSnapshotInterval)
	}
	if raft.DefaultSnapshotThreshold != 1024 {
		t.Errorf("raft.DefaultSnapshotThreshold = %d, want 1024", raft.DefaultSnapshotThreshold)
	}
}

// TestParseFlagsSnapshot проверяет, что значения -snapshot-interval
// и -snapshot-threshold сохраняются в соответствующих полях Values.
func TestParseFlagsSnapshot(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{
		"raft", "-number", "1",
		"--snapshot-interval", "10s",
		"--snapshot-threshold", "2048",
	}

	v := ParseFlags()
	if v.SnapshotInterval != 10*time.Second {
		t.Errorf("SnapshotInterval = %v, want 10s", v.SnapshotInterval)
	}
	if v.SnapshotThreshold != 2048 {
		t.Errorf("SnapshotThreshold = %d, want 2048", v.SnapshotThreshold)
	}
}

// TestParseFlagsTimingDefaults сверяет четыре временных параметра
// по умолчанию с константами пакета raft. Отдельно проверяет, что
// базовый интервал перевыборов равен 750 мс.
func TestParseFlagsTimingDefaults(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{"raft", "-number", "1"}

	v := ParseFlags()
	cases := []struct {
		name string
		got  time.Duration
		want time.Duration
	}{
		{"heartbeat-timeout", v.HeartbeatTimeout, raft.DefaultHeartbeatTimeout},
		{"ticker-timeout", v.TickerTimeout, raft.DefaultTickerTimeout},
		{"reelection-timeout", v.ReelectionTimeout, raft.DefaultReelectionTimeout},
		{"apply-batch-interval", v.ApplyBatchInterval, raft.DefaultApplyBatchInterval},
	}
	for _, tc := range cases {
		if tc.got != tc.want {
			t.Errorf("%s = %v, want default %v", tc.name, tc.got, tc.want)
		}
	}
	if raft.DefaultReelectionTimeout != 750*time.Millisecond {
		t.Errorf("raft.DefaultReelectionTimeout = %v, want 750ms", raft.DefaultReelectionTimeout)
	}
}

// TestParseFlagsTiming проверяет, что значения временных параметров
// из командной строки сохраняются в соответствующих полях Values.
func TestParseFlagsTiming(t *testing.T) {
	origArgs := os.Args
	t.Cleanup(func() { os.Args = origArgs })

	os.Args = []string{
		"raft", "-number", "1",
		"--heartbeat-timeout", "40ms",
		"--ticker-timeout", "30ms",
		"--reelection-timeout", "500ms",
		"--apply-batch-interval", "60ms",
	}

	v := ParseFlags()
	if v.HeartbeatTimeout != 40*time.Millisecond {
		t.Errorf("HeartbeatTimeout = %v, want 40ms", v.HeartbeatTimeout)
	}
	if v.TickerTimeout != 30*time.Millisecond {
		t.Errorf("TickerTimeout = %v, want 30ms", v.TickerTimeout)
	}
	if v.ReelectionTimeout != 500*time.Millisecond {
		t.Errorf("ReelectionTimeout = %v, want 500ms", v.ReelectionTimeout)
	}
	if v.ApplyBatchInterval != 60*time.Millisecond {
		t.Errorf("ApplyBatchInterval = %v, want 60ms", v.ApplyBatchInterval)
	}
}

// TestValidateTimingFlags_TargetProfiles проверяет допустимость временных
// параметров узла и стенда с периодами пульса 33 и 45 мс соответственно.
func TestValidateTimingFlags_TargetProfiles(t *testing.T) {
	profiles := []struct {
		name              string
		heartbeat, ticker time.Duration
		reelection        time.Duration
		applyBatch        time.Duration
	}{
		{"node defaults", 33 * time.Millisecond, 20 * time.Millisecond, 750 * time.Millisecond, 50 * time.Millisecond},
		{"stand profile", 45 * time.Millisecond, 20 * time.Millisecond, 750 * time.Millisecond, 50 * time.Millisecond},
	}
	for _, tc := range profiles {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateTimingFlags(tc.heartbeat, tc.ticker, tc.reelection, tc.applyBatch); err != nil {
				t.Errorf("validateTimingFlags(%v/%v/%v/%v) = %v, want nil", tc.heartbeat, tc.ticker, tc.reelection, tc.applyBatch, err)
			}
		})
	}
}

// TestValidateTimingFlags_Delegation проверяет, что validateTimingFlags
// принимает допустимые значения, а при слишком большом периоде пульса
// сообщает имя параметра и его верхнюю границу.
func TestValidateTimingFlags_Delegation(t *testing.T) {
	if err := validateTimingFlags(33*time.Millisecond, 21*time.Millisecond, 381*time.Millisecond, 50*time.Millisecond); err != nil {
		t.Errorf("validateTimingFlags(pre-change defaults) = %v, want nil", err)
	}

	err := validateTimingFlags(200*time.Millisecond, 21*time.Millisecond, 381*time.Millisecond, 50*time.Millisecond)
	if err == nil {
		t.Fatal("validateTimingFlags = nil, want error for heartbeat 200ms")
	}
	if !strings.Contains(err.Error(), "heartbeat-timeout") || !strings.Contains(err.Error(), "100") {
		t.Errorf("error %q must mention heartbeat-timeout and 100", err)
	}
}

// TestParseFlagsTimingFailFast проверяет, что при слишком коротком
// интервале перевыборов ошибка validateTimingFlags содержит имена
// обоих связанных параметров — периода пульса и интервала перевыборов.
func TestParseFlagsTimingFailFast(t *testing.T) {
	err := validateTimingFlags(33*time.Millisecond, 21*time.Millisecond, 300*time.Millisecond, 50*time.Millisecond)
	if err == nil {
		t.Fatal("validateTimingFlags = nil, want error for C1 violation")
	}
	for _, want := range []string{"reelection-timeout", "heartbeat-timeout"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
}

// TestParseFlagsTimingHelp проверяет, что справка командной строки
// описывает ограничения на временные параметры и окно проверки кворума.
func TestParseFlagsTimingHelp(t *testing.T) {
	fs := flag.NewFlagSet("raft", flag.ContinueOnError)
	var buf bytes.Buffer
	fs.SetOutput(&buf)
	addTimingFlags(fs)
	addTransportFlags(fs)
	_ = fs.Parse([]string{"-h"})

	help := buf.String()
	for _, want := range []string{
		// Профиль умолчаний и производные потолка пульса.
		"400ms", "100ms", "750ms",
		"must not exceed -tcp-rpc-timeout",
		"must be at least -tcp-rpc-timeout",
		// Межпараметрические связи временных флагов.
		"reelection-timeout/10", "10x heartbeat-timeout", "reelection-timeout",
	} {
		if !strings.Contains(help, want) {
			t.Errorf("help output does not contain %q", want)
		}
	}
}
