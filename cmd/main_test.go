package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/internal/config"
	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

// traceShutdownTimeout — предельное время завершения записи трассировки
// в тестовом процессе.
const traceShutdownTimeout = 2 * time.Second

// TestMain запускает вспомогательный узел в дочернем процессе
// или выполняет тесты и завершает запись трассировки.
func TestMain(m *testing.M) {
	if os.Getenv(legacyProcessMarker) == "1" {
		runLegacyProcess()
		os.Exit(0)
	}
	code := m.Run()
	ctx, cancel := context.WithTimeout(context.Background(), traceShutdownTimeout)
	if err := raft.ShutdownTrace(ctx); err != nil {
		_, _ = os.Stderr.WriteString("raft: trace shutdown failed: " + err.Error() + "\n")
		code = 1
	}
	cancel()
	os.Exit(code)
}

// TestRunWithEmptyPeers проверяет запуск и остановку узла без соседей
// в обоих режимах хранения. После остановки проверяет завершение горутин.
func TestRunWithEmptyPeers(t *testing.T) {
	for _, profile := range []struct {
		name  string
		start func(*config.Values) (func(), error)
	}{{"atomic", runWith}, {"legacy", legacyStarter}} {
		t.Run(profile.name, func(t *testing.T) {
			t.Cleanup(leaktest.CheckTimeout(t, raft.LeaktestBudget))

			values := newTestValues(t)
			values.Peers = map[int]net.Addr{}

			stop, err := profile.start(&values)
			if err != nil {
				t.Fatalf("runWith returned unexpectedly: %v", err)
			}
			t.Cleanup(stop)
			waitTCPReady(t, values.HTTPAddress.String(), traceSubprocessStartup)

		})
	}
}

// TestRunWithNonDefaultNodeFlags проверяет запуск и остановку узла,
// когда заданы нестандартные значения времени ожидания RPC, размера пула
// соединений, интервала и порога создания снимков.
func TestRunWithNonDefaultNodeFlags(t *testing.T) {
	for _, profile := range []struct {
		name  string
		start func(*config.Values) (func(), error)
	}{{"atomic", runWith}, {"legacy", legacyStarter}} {
		t.Run(profile.name, func(t *testing.T) {
			t.Cleanup(leaktest.CheckTimeout(t, raft.LeaktestBudget))

			values := newTestValues(t)
			values.Peers = map[int]net.Addr{}
			values.TCPRPCTimeout = 500 * time.Millisecond
			values.MaxPool = 8
			values.SnapshotInterval = time.Second
			values.SnapshotThreshold = 32

			stop, err := profile.start(&values)
			if err != nil {
				t.Fatalf("runWith with non-default node flags returned unexpectedly: %v", err)
			}
			t.Cleanup(stop)
			waitTCPReady(t, values.HTTPAddress.String(), traceSubprocessStartup)

		})
	}
}

// TestRunWithStatsOutputDisabled проверяет запуск и остановку узла
// при отключённом выводе периодической статистики.
func TestRunWithStatsOutputDisabled(t *testing.T) {
	for _, profile := range []struct {
		name  string
		start func(*config.Values) (func(), error)
	}{{"atomic", runWith}, {"legacy", legacyStarter}} {
		t.Run(profile.name, func(t *testing.T) {
			t.Cleanup(leaktest.CheckTimeout(t, raft.LeaktestBudget))

			values := newTestValues(t)
			values.Peers = map[int]net.Addr{}
			values.StatsOutput = false

			stop, err := profile.start(&values)
			if err != nil {
				t.Fatalf("runWith with stats output disabled returned unexpectedly: %v", err)
			}
			t.Cleanup(stop)
			waitTCPReady(t, values.HTTPAddress.String(), traceSubprocessStartup)

		})
	}
}

// TestRunWithPeerConnect запускает узел, подключённый к серверу-соседу.
func TestRunWithPeerConnect(t *testing.T) {
	for _, profile := range []struct {
		name  string
		start func(*config.Values) (func(), error)
	}{{"atomic", runWith}, {"legacy", legacyStarter}} {
		t.Run(profile.name, func(t *testing.T) {
			t.Cleanup(leaktest.CheckTimeout(t, raft.LeaktestBudget))

			peerReady := make(chan any)
			commitChannel := make(chan raft.CommitEntry)
			readerDone := make(chan any)
			go func() {
				defer close(readerDone)
				for range commitChannel {
				}
			}()
			peerTransport, err := transp.NewTCPTransport(":0", transp.TCPTimeouts{}, 0)
			if err != nil {
				t.Fatalf("transp.NewTCPTransport: %v", err)
			}
			peer := raft.New(&raft.Config{
				Fsm:                  raft.NewCommitChannelFSM(commitChannel),
				RequireAtomicStorage: true,
				PeerIds:              []int{},
				ServerID:             1,
				Storage:              store.NewMapStorage(),
				Transport:            peerTransport,
			}, peerReady)
			peer.Serve()
			close(peerReady)
			t.Cleanup(func() {
				peer.Shutdown()
				close(commitChannel)
				<-readerDone
			})

			values := newTestValues(t)
			values.Peers = map[int]net.Addr{1: peer.GetListenAddr()}

			stop, err := profile.start(&values)
			if err != nil {
				t.Fatalf("runWith returned: %v", err)
			}
			t.Cleanup(stop)
			waitTCPReady(t, values.HTTPAddress.String(), traceSubprocessStartup)

		})
	}
}

// TestTransportTimeouts проверяет перенос параметров узла в TCPTimeouts,
// равенство ResponseTimeout и GenericRPCTimeout и сохранение нулевых значений.
func TestTransportTimeouts(t *testing.T) {
	tests := []struct {
		name   string
		values config.Values
		want   transp.TCPTimeouts
	}{
		{
			name: "distinct values map field to field",
			values: config.Values{
				TCPConnectTimeout:      11 * time.Millisecond,
				TCPRPCTimeout:          22 * time.Millisecond,
				InstallSnapshotTimeout: 33 * time.Millisecond,
			},
			want: transp.TCPTimeouts{
				ConnectionTimeout:      11 * time.Millisecond,
				GenericRPCTimeout:      22 * time.Millisecond,
				InstallSnapshotTimeout: 33 * time.Millisecond,
				ResponseTimeout:        22 * time.Millisecond,
			},
		},
		{
			name: "response equals generic",
			values: config.Values{
				TCPRPCTimeout: 77 * time.Millisecond,
			},
			want: transp.TCPTimeouts{
				GenericRPCTimeout: 77 * time.Millisecond,
				ResponseTimeout:   77 * time.Millisecond,
			},
		},
		{
			name:   "zero values give zero struct",
			values: config.Values{},
			want:   transp.TCPTimeouts{},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := transportTimeouts(&tc.values)
			if got != tc.want {
				t.Errorf("transportTimeouts(%+v) = %+v, want %+v", tc.values, got, tc.want)
			}
		})
	}
}

// newTestValues задаёт узлу свободные порты на локальном адресе
// и временный каталог для хранения данных.
func newTestValues(t *testing.T) config.Values {
	t.Helper()
	httpAddr, err := net.ResolveTCPAddr("tcp", freeTCPAddr(t))
	if err != nil {
		t.Fatal(err)
	}
	rpcAddr, err := net.ResolveTCPAddr("tcp", freeTCPAddr(t))
	if err != nil {
		t.Fatal(err)
	}
	return config.Values{
		Number:      0,
		HTTPAddress: httpAddr,
		RPCAddress:  rpcAddr,
		DataDir:     t.TempDir(),
	}
}

// TestStartPprofDisabledByDefault проверяет, что без адреса сервера
// сбор сведений о конкуренции за мьютексы остаётся отключённым,
// а возвращённую функцию остановки можно вызвать.
func TestStartPprofDisabledByDefault(t *testing.T) {
	values := newTestValues(t)
	values.BlockProfileRate = 1
	values.MutexProfileFraction = 1

	stop := startPprof(&values)
	if stop == nil {
		t.Fatal("startPprof returned nil stop function")
	}
	stop()

	// SetMutexProfileFraction с отрицательным аргументом только возвращает
	// текущее значение, не изменяя его.
	if fraction := runtime.SetMutexProfileFraction(-1); fraction != 0 {
		t.Errorf("MutexProfileFraction = %d, want 0", fraction)
	}
}

// TestPprofMuxEndpoints проверяет доступность профилей на отдельном
// мультиплексоре.
func TestPprofMuxEndpoints(t *testing.T) {
	srv := httptest.NewServer(pprofMux())
	defer srv.Close()

	paths := []string{
		"/debug/pprof/",
		"/debug/pprof/block",
		"/debug/pprof/mutex",
		"/debug/pprof/profile?seconds=1",
	}
	for _, path := range paths {
		resp, err := http.Get(srv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s: status = %d, want 200", path, resp.StatusCode)
		}
		if len(body) == 0 {
			t.Errorf("GET %s: empty body", path)
		}
	}
}

// TestStartPprofServesProfiles проверяет доступность профилей по заданному
// адресу и завершение работы сервера при вызове функции остановки.
func TestStartPprofServesProfiles(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}

	values := newTestValues(t)
	values.PprofAddress = addr
	stop := startPprof(&values)
	defer stop()

	url := "http://" + addr + "/debug/pprof/block"
	var resp *http.Response
	for range 50 {
		resp, err = http.Get(url)
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	if resp != nil {
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s: status = %d, want 200", url, resp.StatusCode)
		}
	}
}
