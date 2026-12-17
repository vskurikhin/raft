package pkg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/api"
	"github.com/vskurikhin/raft/pkg/kvclient"
	"github.com/vskurikhin/raft/pkg/kvservice"
	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

func init() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)
}

// Интервалы опроса и время ожидания операций на тестовом стенде.
const (
	// _pollInterval — пауза между проверками готовности сервиса
	// или наличия единственного лидера.
	_pollInterval = 10 * time.Millisecond

	// _testReelectionTimeout задаёт базовый интервал перевыборов на стенде
	// независимо от значения raft.DefaultReelectionTimeout.
	_testReelectionTimeout = 430 * time.Millisecond

	// _maxElectionTimeout — верхняя граница случайного интервала до выборов.
	_maxElectionTimeout = 2 * _testReelectionTimeout

	// _maxReplicationBackoff — верхняя граница задержки между попытками
	// репликации при периоде пульса 33 мс на стенде.
	_maxReplicationBackoff = 1000 * time.Millisecond

	// _singleLeaderBudget задаёт время ожидания единственного лидера.
	// В расчёт входят три максимальных интервала выборов и максимальная
	// задержка перед повторной попыткой репликации.
	_singleLeaderBudget = 3*_maxElectionTimeout + _maxReplicationBackoff

	// _serviceReadyBudget задаёт время, в течение которого стенд
	// повторяет проверку готовности сервиса после перезапуска.
	_serviceReadyBudget = _singleLeaderBudget

	// _serviceProbeTimeout ограничивает время одного HTTP-запроса
	// для проверки готовности сервиса.
	_serviceProbeTimeout = 1800 * time.Millisecond

	// _clientOpTimeout ограничивает время выполнения Put, ConsensusGet,
	// WeakGet и Delete с учётом повторных запросов.
	_clientOpTimeout = 1800 * time.Millisecond

	// _clientOpTimeoutCAS ограничивает время выполнения CAS с учётом повторных запросов.
	_clientOpTimeoutCAS = 2400 * time.Millisecond

	// _clientOpTimeoutProbe ограничивает время одного чтения при проверке
	// отсутствия ключа или ожидании заданного значения в WaitForKeyValue.
	_clientOpTimeoutProbe = 1500 * time.Millisecond

	// _clientOpTimeoutShort задаёт срок действия контекста в проверках,
	// которые ожидают ошибку context.DeadlineExceeded.
	_clientOpTimeoutShort = 900 * time.Millisecond

	// _waitKeyValueBudget задаёт время, отведённое на повторные чтения
	// в WaitForKeyValue до заключительной проверки.
	_waitKeyValueBudget = 2 * time.Second
)

// Harness — стенд для системных тестов службы KV и её клиента.
// Мьютекс h.mu защищает адреса сервисов и признаки их работы и подключения.
// Перед остановкой сервиса или подключением к соседям стенд освобождает h.mu.
type Harness struct {
	mu sync.Mutex

	n int

	// kvCluster — список всех экземпляров KVService, участвующих в кластере.
	// Индекс сервиса в этом списке является его идентификатором (ID) в кластере.
	kvCluster []*kvservice.KVService

	// kvServiceAddrs — список HTTP-адресов (localhost:<PORT>), на которых
	// сервисы KV принимают клиентские команды.
	kvServiceAddrs []string

	storage   []*store.MapStorage
	snapshots []*harnessSnapshots

	t *testing.T

	// connected содержит по одному логическому значению для каждого сервера
	// кластера и указывает, подключён ли сервер в данный момент к остальным
	// узлам (если false, сервер изолирован, и сообщения не передаются ни к нему,
	// ни от него).
	connected []bool

	// alive содержит по одному логическому значению для каждого сервера
	// кластера и указывает, работает ли он в данный момент (false означает,
	// что сервер был аварийно остановлен и ещё не перезапущен).
	// Если connected == true, то сервер обязательно считается работающим.
	alive []bool

	// ctx — контекст, используемый HTTP-клиентом при выполнении команд в тестах.
	// ctxCancel — функция для его отмены.
	ctx       context.Context
	ctxCancel func()
}

func NewHarness(t *testing.T, n int) *Harness {
	kvss := make([]*kvservice.KVService, n)
	ready := make(chan any)
	connected := make([]bool, n)
	alive := make([]bool, n)
	storage := make([]*store.MapStorage, n)
	snapshots := make([]*harnessSnapshots, n)

	// Создать все экземпляры KVService, входящие в этот кластер.
	for i := range n {
		peerIds := make([]int, 0)
		for p := range n {
			if p != i {
				peerIds = append(peerIds, p)
			}
		}

		storage[i] = store.NewMapStorage()
		snapshots[i] = &harnessSnapshots{InmemSnapshot: store.NewInmemSnapshot()}
		kvss[i] = newKVServiceWithTestProfile(t, i, peerIds, storage[i], snapshots[i], ready)
		alive[i] = true
	}

	// Соединить Raft-узлы всех сервисов между собой и закрыть канал ready,
	// уведомив их о том, что кластер полностью готов к работе.
	for i := range n {
		for j := range n {
			if i != j {
				_ = kvss[i].ConnectToRaftPeer(j, kvss[j].GetRaftListenAddr())
			}
		}
		connected[i] = true
	}
	close(ready)

	// Каждый экземпляр KVService обслуживает REST API на своём TCP-порту.
	// Порт назначает ядро (":0"): фиксированные порты приводили к конфликтам
	// при параллельном запуске тестовых процессов.
	kvServiceAddrs := make([]string, n)
	for i := range n {
		if err := kvss[i].ServeHTTP(":0"); err != nil {
			t.Fatalf("ServeHTTP for service %d: %v", i, err)
		}
		kvServiceAddrs[i] = clientAddr(t, kvss[i])
	}

	ctx, ctxCancel := context.WithCancel(context.Background())

	h := &Harness{
		n:              n,
		kvCluster:      kvss,
		kvServiceAddrs: kvServiceAddrs,
		t:              t,
		connected:      connected,
		alive:          alive,
		storage:        storage,
		snapshots:      snapshots,
		ctx:            ctx,
		ctxCancel:      ctxCancel,
	}
	return h
}

// newKVServiceWithTestProfile создаёт сервис с базовым интервалом выборов
// _testReelectionTimeout и обязательным атомарным хранением. При каждом
// создании проверяет, что EnableManagedRetention успешно вызван ровно раз.
// Порт TCP назначает система. Сервер закрывает транспорт при остановке.
func newKVServiceWithTestProfile(t *testing.T, id int, peerIds []int, storage *store.MapStorage, snapshots *harnessSnapshots, ready chan any) *kvservice.KVService {
	t.Helper()
	transport, err := transp.NewTCPTransport(":0", transp.TCPTimeouts{}, 0)
	if err != nil {
		t.Fatalf("newKVServiceWithTestProfile(%d): failed to create TCP transport: %v", id, err)
	}
	before := snapshots.enabled.Load()
	kvs := kvservice.New(&kvservice.Config{
		Config: raft.Config{
			ReelectionTimeout:    _testReelectionTimeout,
			ServerID:             id,
			PeerIds:              peerIds,
			Storage:              storage,
			SnapshotStore:        snapshots,
			RequireAtomicStorage: true,
			Transport:            transport,
		},
	}, ready)
	if snapshots.enabled.Load() != before+1 {
		t.Fatal("constructor did not select atomic managed snapshots")
	}
	return kvs
}

func (h *Harness) DisconnectServiceFromPeers(id int) {
	tlog("Disconnect %d", id)
	h.kvCluster[id].DisconnectFromAllRaftPeers()
	for j := 0; j < h.n; j++ {
		if j != id {
			_ = h.kvCluster[j].DisconnectFromRaftPeer(id)
		}
	}
	h.mu.Lock()
	h.connected[id] = false
	h.mu.Unlock()
}

func (h *Harness) ReconnectServiceToPeers(id int) {
	tlog("Reconnect %d", id)
	alive := h.aliveSnapshot()
	for j := 0; j < h.n; j++ {
		if j != id && alive[j] {
			if err := h.kvCluster[id].ConnectToRaftPeer(j, h.kvCluster[j].GetRaftListenAddr()); err != nil {
				h.t.Fatal(err)
			}
			if err := h.kvCluster[j].ConnectToRaftPeer(id, h.kvCluster[id].GetRaftListenAddr()); err != nil {
				h.t.Fatal(err)
			}
		}
	}
	h.mu.Lock()
	h.connected[id] = true
	h.mu.Unlock()
}

// clientAddr возвращает адрес для тестового клиента в формате localhost:порт.
// Порт берётся из фактического адреса HTTP-сервера.
func clientAddr(t *testing.T, kvs *kvservice.KVService) string {
	t.Helper()
	addr := kvs.GetHTTPListenAddr()
	if addr == "" {
		t.Fatal("service has no HTTP listen address; ServeHTTP was not called")
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("cannot parse HTTP listen address %q: %v", addr, err)
	}
	return net.JoinHostPort("localhost", port)
}

// aliveSnapshot возвращает копию alive. Метод сам захватывает h.mu.
func (h *Harness) aliveSnapshot() []bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]bool, h.n)
	copy(out, h.alive)
	return out
}

// connectedSnapshot возвращает копию connected. Метод сам захватывает h.mu.
func (h *Harness) connectedSnapshot() []bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]bool, h.n)
	copy(out, h.connected)
	return out
}

// aliveAddrs возвращает копию адресов работающих сервисов под защитой h.mu.
// Перезапуск сервиса может изменить его адрес на стенде.
func (h *Harness) aliveAddrs() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	addrs := make([]string, 0, h.n)
	for i := range h.n {
		if h.alive[i] {
			addrs = append(addrs, h.kvServiceAddrs[i])
		}
	}
	return addrs
}

// CrashService имитирует сбой сервиса. Стенд отключает узел от соседей
// и останавливает сервис, сохраняя данные для перезапуска.
func (h *Harness) CrashService(id int) {
	tlog("Crash %d", id)
	h.DisconnectServiceFromPeers(id)
	h.mu.Lock()
	h.alive[id] = false
	h.mu.Unlock()
	if err := h.kvCluster[id].Shutdown(); err != nil {
		h.t.Errorf("error while shutting down service %d: %v", id, err)
	}
}

// RestartService заново создаёт сервис с сохранёнными данными, подключает
// его к работающим соседям, обновляет адрес и ждёт готовности.
func (h *Harness) RestartService(id int) {
	if h.aliveSnapshot()[id] {
		log.Fatalf("id=%d is alive in RestartService", id)
	}
	tlog("Restart %d", id)

	peerIds := make([]int, 0)
	for p := range h.n {
		if p != id {
			peerIds = append(peerIds, p)
		}
	}
	ready := make(chan any)
	h.kvCluster[id] = newKVServiceWithTestProfile(h.t, id, peerIds, h.storage[id], h.snapshots[id], ready)
	// Рестарт на ":0" даёт НОВЫЙ порт: адрес сервиса обязан быть обновлён,
	// иначе клиенты, собранные из kvServiceAddrs, обращались бы к порту
	// прежней инкарнации.
	if err := h.kvCluster[id].ServeHTTP(":0"); err != nil {
		h.t.Fatalf("ServeHTTP for restarted service %d: %v", id, err)
	}
	addr := clientAddr(h.t, h.kvCluster[id])

	h.ReconnectServiceToPeers(id)
	close(ready)
	h.mu.Lock()
	h.kvServiceAddrs[id] = addr
	h.alive[id] = true
	h.mu.Unlock()
	// replace: фиксированная пауза заменена опросом наблюдаемого признака
	// готовности — завершённый round-trip через /verifyleader/ доказывает
	// одновременно обслуживание HTTP и отзывчивость Raft-узла.
	h.waitForServiceReady(id)
}

// waitForServiceReady ждёт готовности сервиса после перезапуска.
// Стенд сверяет порт HTTP с сохранённым адресом, проверяет наличие
// адреса транспорта Raft и отправляет GET /verifyleader/ напрямую узлу.
//
// Ожидается HTTP 200 и статус StatusOK или StatusNotLeader в теле ответа.
// Готовность отдельного узла не гарантирует наличия кворума.
func (h *Harness) waitForServiceReady(id int) {
	h.t.Helper()
	deadline := time.Now().Add(_serviceReadyBudget)
	for time.Now().Before(deadline) {
		if h.serviceReady(id) {
			return
		}
		// poll-интервал condition-wait (не фиксированная пауза).
		time.Sleep(_pollInterval)
	}
	h.t.Fatalf("restarted service %d did not become ready within %v\n  %s",
		id, _serviceReadyBudget, h.serviceStates())
}

// serviceReady проверяет адреса и ответ сервиса по правилам waitForServiceReady.
func (h *Harness) serviceReady(id int) bool {
	kvs := h.kvCluster[id]

	// R1: адрес HTTP-слушателя обновлён и совпадает с адресом инкарнации.
	addr := kvs.GetHTTPListenAddr()
	if addr == "" {
		return false
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	h.mu.Lock()
	want := h.kvServiceAddrs[id]
	h.mu.Unlock()
	derived := net.JoinHostPort("localhost", port)
	if derived != want {
		return false
	}

	// R2: слушатель Raft-транспорта новой инкарнации открыт.
	if kvs.GetRaftListenAddr() == nil {
		return false
	}

	// R3: завершённый round-trip через существующий эндпоинт.
	ctx, cancel := context.WithTimeout(h.ctx, _serviceProbeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		"http://"+want+"/verifyleader/", nil)
	if err != nil {
		return false
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return false
	}
	var sr api.StatusResponse
	if err := json.NewDecoder(resp.Body).Decode(&sr); err != nil {
		return false
	}
	return sr.RespStatus == api.StatusOK || sr.RespStatus == api.StatusNotLeader
}

// serviceStates возвращает строку состояния всех сервисов (id, IsLeader,
// connected, alive, HTTP-адрес) для диагностики при исчерпании бюджета.
func (h *Harness) serviceStates() string {
	h.mu.Lock()
	connected := make([]bool, h.n)
	alive := make([]bool, h.n)
	copy(connected, h.connected)
	copy(alive, h.alive)
	h.mu.Unlock()

	var sb strings.Builder
	sb.WriteString("state:")
	for i := range h.n {
		leader := h.kvCluster[i].IsLeader()
		h.mu.Lock()
		addr := h.kvServiceAddrs[i]
		h.mu.Unlock()
		_, _ = fmt.Fprintf(&sb, " [%d: isLeader=%t connected=%t alive=%t http=%s]",
			i, leader, connected[i], alive[i], addr)
	}
	return sb.String()
}

// DisableHTTPResponsesFromService отключает отправку ответов в формате JSON.
// Сервис продолжает обрабатывать запросы.
func (h *Harness) DisableHTTPResponsesFromService(id int) {
	tlog("Disabling HTTP responses from %d", id)
	h.kvCluster[id].ToggleHTTPResponsesEnabled(false)
}

func (h *Harness) Shutdown() {
	for i := range h.n {
		h.kvCluster[i].DisconnectFromAllRaftPeers()
		h.mu.Lock()
		h.connected[i] = false
		h.mu.Unlock()
	}

	// Эти вызовы помогают HTTP-серверу внутри KVService корректно завершить работу.
	http.DefaultClient.CloseIdleConnections()
	h.ctxCancel()

	for i := range h.n {
		// Короткая секция h.mu: сам Shutdown сервиса выполняется вне её.
		h.mu.Lock()
		wasAlive := h.alive[i]
		h.alive[i] = false
		h.mu.Unlock()

		if wasAlive {
			if err := h.kvCluster[i].Shutdown(); err != nil {
				h.t.Errorf("error while shutting down service %d: %v", i, err)
			}
		}
	}
}

// NewClient создаёт клиента со списком адресов работающих сервисов.
func (h *Harness) NewClient() *kvclient.KVClient {
	return kvclient.New(h.aliveAddrs())
}

// NewClientWithRandomAddrsOrder создаёт клиента со случайным порядком
// адресов работающих сервисов.
func (h *Harness) NewClientWithRandomAddrsOrder() *kvclient.KVClient {
	addrs := h.aliveAddrs()
	// keep: легитимная рандомизация порядка адресов — предмет теста
	// (клиент обязан находить лидера при любом порядке). Инъекция
	// детерминированного RNG отклонена.
	rand.Shuffle(len(addrs), func(i, j int) {
		addrs[i], addrs[j] = addrs[j], addrs[i]
	})
	return kvclient.New(addrs)
}

// NewClientSingleService создаёт клиента с текущим адресом сервиса id.
// При ответе StatusNotLeader клиент повторяет запрос по этому же адресу,
// пока действует контекст операции.
func (h *Harness) NewClientSingleService(id int) *kvclient.KVClient {
	// Копия, а не срез поверх общего массива: aliasing позволял клиенту
	// увидеть адрес другой инкарнации после RestartService.
	h.mu.Lock()
	addrs := []string{h.kvServiceAddrs[id]}
	h.mu.Unlock()
	return kvclient.New(addrs)
}

// ServiceAddr возвращает текущий HTTP-адрес сервиса id под защитой h.mu.
// После перезапуска порт может измениться.
func (h *Harness) ServiceAddr(id int) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.kvServiceAddrs[id]
}

// CheckSingleLeader ждёт появления единственного лидера среди подключённых
// сервисов и возвращает его идентификатор. Время ожидания задаёт
// _singleLeaderBudget.
func (h *Harness) CheckSingleLeader() int {
	h.t.Helper()
	return h.WaitForSingleLeader(_singleLeaderBudget)
}

// Try*/Check* — две формы одних и тех же проверок.
//
// Try*-варианты возвращают ошибку и НЕ обращаются к *testing.T: только
// они допустимы внутри worker-горутин (t.Error*/t.Fatal* из горутины
// после конца теста — гонка и паника). Check*-варианты — тонкие обёртки,
// репортящие ту же ошибку через h.t; они вызываются только из тестовой
// горутины.

// TryPut отправляет через клиента c запрос Put. Возвращает
// (prevValue, keyFound, error) без обращения к *testing.T.
func (h *Harness) TryPut(c *kvclient.KVClient, key, value string) (string, bool, error) {
	ctx, cancel := context.WithTimeout(h.ctx, _clientOpTimeout)
	defer cancel()
	return c.Put(ctx, key, value)
}

// TryGet отправляет через клиента c запрос консенсусного чтения ConsensusGet
// и проверяет, что ключ найден и его значение совпадает с ожидаемым.
// Возвращает ошибку без обращения к *testing.T.
func (h *Harness) TryGet(c *kvclient.KVClient, key string, wantValue string) error {
	ctx, cancel := context.WithTimeout(h.ctx, _clientOpTimeout)
	defer cancel()
	gv, f, err := c.ConsensusGet(ctx, key)
	if err != nil {
		return err
	}
	if !f {
		return fmt.Errorf("got found=false, want true for key=%s", key)
	}
	if gv != wantValue {
		return fmt.Errorf("got value=%v, want %v for key=%s", gv, wantValue, key)
	}
	return nil
}

// TryWeakGet отправляет через клиента c запрос слабого чтения WeakGet и
// проверяет, что ключ найден и его значение совпадает с ожидаемым.
// Возвращает ошибку без обращения к *testing.T.
func (h *Harness) TryWeakGet(c *kvclient.KVClient, key string, wantValue string) error {
	ctx, cancel := context.WithTimeout(h.ctx, _clientOpTimeout)
	defer cancel()
	wv, f, err := c.WeakGet(ctx, key)
	if err != nil {
		return err
	}
	if !f {
		return fmt.Errorf("got found=false, want true for key=%s", key)
	}
	if wv != wantValue {
		return fmt.Errorf("got value=%v, want %v for key=%s", wv, wantValue, key)
	}
	return nil
}

// TryCAS отправляет через клиента c запрос CAS. Возвращает
// (prevValue, keyFound, error) без обращения к *testing.T.
func (h *Harness) TryCAS(c *kvclient.KVClient, key, compare, value string) (string, bool, error) {
	ctx, cancel := context.WithTimeout(h.ctx, _clientOpTimeoutCAS)
	defer cancel()
	return c.CAS(ctx, key, compare, value)
}

// TryDelete отправляет через клиента c запрос Delete и проверяет, что
// он завершился без ошибок. Возвращает ошибку без обращения к *testing.T.
func (h *Harness) TryDelete(c *kvclient.KVClient, key string) error {
	ctx, cancel := context.WithTimeout(h.ctx, _clientOpTimeout)
	defer cancel()
	_, _, err := c.Delete(ctx, key)
	return err
}

// TryGetNotFound отправляет через клиента c запрос консенсусного чтения
// ConsensusGet и проверяет, что ключ отсутствует. Возвращает ошибку без
// обращения к *testing.T.
func (h *Harness) TryGetNotFound(c *kvclient.KVClient, key string) error {
	ctx, cancel := context.WithTimeout(h.ctx, _clientOpTimeoutProbe)
	defer cancel()
	_, f, err := c.ConsensusGet(ctx, key)
	if err != nil {
		return err
	}
	if f {
		return fmt.Errorf("got found=true, want false for key=%s", key)
	}
	return nil
}

// TryWeakGetNotFound отправляет через клиента c запрос слабого чтения
// WeakGet и проверяет, что ключ отсутствует. Возвращает ошибку без
// обращения к *testing.T.
func (h *Harness) TryWeakGetNotFound(c *kvclient.KVClient, key string) error {
	ctx, cancel := context.WithTimeout(h.ctx, _clientOpTimeoutProbe)
	defer cancel()
	_, f, err := c.WeakGet(ctx, key)
	if err != nil {
		return err
	}
	if f {
		return fmt.Errorf("got found=true, want false for key=%s", key)
	}
	return nil
}

// WaitForSingleLeader возвращает идентификатор единственного лидера
// среди подключённых сервисов. Если лидеров несколько или нет ни одного,
// метод продолжает опрос. По истечении времени завершает тест с ошибкой.
func (h *Harness) WaitForSingleLeader(timeout time.Duration) int {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		connected := h.connectedSnapshot()
		leaderId, multiple := -1, false
		for i := range h.n {
			if !connected[i] || !h.kvCluster[i].IsLeader() {
				continue
			}
			if leaderId >= 0 {
				multiple = true
				break
			}
			leaderId = i
		}
		if !multiple && leaderId >= 0 {
			return leaderId
		}
		if !time.Now().Before(deadline) {
			break
		}
		// poll-интервал condition-wait (не фиксированная пауза).
		time.Sleep(_pollInterval)
	}
	h.t.Fatalf(
		"no single leader within budget %v (polled %v):\n"+
			"  expected: exactly one leader among connected services\n  %s",
		timeout, _pollInterval, h.serviceStates(),
	)
	return -1
}

// CheckPut отправляет через клиента c запрос Put и проверяет, что он
// завершился без ошибок. Возвращает (prevValue, keyFound).
// Вызывается только из тестовой горутины (см. TryPut).
func (h *Harness) CheckPut(c *kvclient.KVClient, key, value string) (string, bool) {
	h.t.Helper()
	pv, f, err := h.TryPut(c, key, value)
	if err != nil {
		h.t.Error(err)
	}
	return pv, f
}

// CheckGet отправляет через клиента c запрос консенсусного чтения
// ConsensusGet и проверяет отсутствие ошибок. Также проверяет, что ключ
// найден и его значение совпадает с ожидаемым. Вызывается только из
// тестовой горутины (см. TryGet).
func (h *Harness) CheckGet(c *kvclient.KVClient, key string, wantValue string) {
	h.t.Helper()
	if err := h.TryGet(c, key, wantValue); err != nil {
		h.t.Error(err)
	}
}

// CheckWeakGet отправляет через клиента c запрос слабого чтения WeakGet
// и проверяет отсутствие ошибок. Также проверяет, что ключ найден и его
// значение совпадает с ожидаемым. Вызывается только из тестовой горутины
// (см. TryWeakGet).
func (h *Harness) CheckWeakGet(c *kvclient.KVClient, key string, wantValue string) {
	h.t.Helper()
	if err := h.TryWeakGet(c, key, wantValue); err != nil {
		h.t.Error(err)
	}
}

// CheckCAS отправляет через клиента c запрос CAS и проверяет, что он
// завершился без ошибок. Возвращает (prevValue, keyFound).
// Вызывается только из тестовой горутины (см. TryCAS).
func (h *Harness) CheckCAS(c *kvclient.KVClient, key, compare, value string) (string, bool) {
	h.t.Helper()
	pv, f, err := h.TryCAS(c, key, compare, value)
	if err != nil {
		h.t.Error(err)
	}
	return pv, f
}

// CheckDelete отправляет через клиента c запрос Delete и проверяет, что
// он завершился без ошибок. Вызывается только из тестовой горутины
// (см. TryDelete).
func (h *Harness) CheckDelete(c *kvclient.KVClient, key string) {
	h.t.Helper()
	if err := h.TryDelete(c, key); err != nil {
		h.t.Error(err)
	}
}

// CheckDeleteGone отправляет через клиента c запрос Delete, а затем
// слабым чтением WeakGet проверяет, что ключ отсутствует (found=false).
// Вызывается только из тестовой горутины (см. TryDelete и
// TryWeakGetNotFound).
func (h *Harness) CheckDeleteGone(c *kvclient.KVClient, key string) {
	h.t.Helper()
	h.CheckDelete(c, key)
	if err := h.TryWeakGetNotFound(c, key); err != nil {
		h.t.Error(err)
	}
}

// CheckGetNotFound отправляет через клиента c запрос консенсусного чтения
// ConsensusGet и проверяет отсутствие ошибок, а также то, что указанный
// ключ отсутствует в сервисе. Вызывается только из тестовой горутины
// (см. TryGetNotFound).
func (h *Harness) CheckGetNotFound(c *kvclient.KVClient, key string) {
	h.t.Helper()
	if err := h.TryGetNotFound(c, key); err != nil {
		h.t.Error(err)
	}
}

// CheckWeakGetNotFound отправляет через клиента c запрос слабого чтения
// WeakGet и проверяет отсутствие ошибок, а также то, что указанный ключ
// отсутствует в сервисе. Вызывается только из тестовой горутины
// (см. TryWeakGetNotFound).
func (h *Harness) CheckWeakGetNotFound(c *kvclient.KVClient, key string) {
	h.t.Helper()
	if err := h.TryWeakGetNotFound(c, key); err != nil {
		h.t.Error(err)
	}
}

// CheckGetTimesOut с помощью errors.Is проверяет, что ошибка ConsensusGet
// соответствует context.DeadlineExceeded.
func (h *Harness) CheckGetTimesOut(c *kvclient.KVClient, key string) {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), _clientOpTimeoutShort)
	defer cancel()
	_, _, err := c.ConsensusGet(ctx, key)
	if err == nil {
		h.t.Error("got err nil; want an error wrapping context.DeadlineExceeded")
		return
	}
	// Проверка по фактической цепочке ошибок, а не по подстроке
	// kvclient.Get → send → sendJSONRequest →
	// http.Client.Do возвращает *url.Error, оборачивающий
	// context.DeadlineExceeded, и send возвращает его как есть при
	// ctx.Err() != nil. Ветка «commit failed; please retry»
	// (kvclient StatusFailedCommit) контекст НЕ оборачивает — если
	// сценарий уйдёт в неё, тест обязан упасть, а не молча пройти.
	if !errors.Is(err, context.DeadlineExceeded) {
		h.t.Errorf("got err %v (%T); want an error wrapping context.DeadlineExceeded", err, err)
	}
}

// CheckWeakGetTimesOut с помощью errors.Is проверяет, что ошибка WeakGet
// соответствует context.DeadlineExceeded.
func (h *Harness) CheckWeakGetTimesOut(c *kvclient.KVClient, key string) {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), _clientOpTimeoutShort)
	defer cancel()
	_, _, err := c.WeakGet(ctx, key)
	if err == nil {
		h.t.Error("got err nil; want an error wrapping context.DeadlineExceeded")
		return
	}
	// Проверка по фактической цепочке ошибок, а не по подстроке:
	// kvclient.WeakGet → sendGet → sendJSONGetRequest → http.Client.Do
	// возвращает *url.Error, оборачивающий context.DeadlineExceeded,
	// и sendGet возвращает его как есть при ctx.Err() != nil.
	if !errors.Is(err, context.DeadlineExceeded) {
		h.t.Errorf("got err %v (%T); want an error wrapping context.DeadlineExceeded", err, err)
	}
}

// CheckDeleteTimesOut с помощью errors.Is проверяет, что ошибка Delete
// соответствует context.DeadlineExceeded.
func (h *Harness) CheckDeleteTimesOut(c *kvclient.KVClient, key string) {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), _clientOpTimeoutShort)
	defer cancel()
	_, _, err := c.Delete(ctx, key)
	if err == nil {
		h.t.Error("got err nil; want an error wrapping context.DeadlineExceeded")
		return
	}
	// Проверка по фактической цепочке ошибок, а не по подстроке:
	// kvclient.Delete → send → sendJSONRequest → http.Client.Do
	// возвращает *url.Error, оборачивающий context.DeadlineExceeded,
	// и send возвращает его как есть при ctx.Err() != nil. Ветка
	// «commit failed; please retry» (kvclient StatusFailedCommit) контекст
	// НЕ оборачивает — если сценарий уйдёт в неё, тест обязан упасть,
	// а не молча пройти.
	if !errors.Is(err, context.DeadlineExceeded) {
		h.t.Errorf("got err %v (%T); want an error wrapping context.DeadlineExceeded", err, err)
	}
}

// WaitForKeyValue повторяет сильное чтение, пока оно не вернёт expectedValue
// без ошибки. В цикле признак наличия ключа не проверяется. Когда время опроса
// истекает, CheckGet повторно читает ключ, проверяет его наличие и значение
// и сообщает об ошибке через h.t.Error.
func (h *Harness) WaitForKeyValue(c *kvclient.KVClient, key, expectedValue string) {
	h.t.Helper()
	deadline := time.Now().Add(_waitKeyValueBudget)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(h.ctx, _clientOpTimeoutProbe)
		val, _, err := c.ConsensusGet(ctx, key)
		cancel()
		if err == nil && val == expectedValue {
			return
		}
		// poll-интервал condition-wait (не фиксированная пауза).
		time.Sleep(20 * time.Millisecond)
	}
	h.CheckGet(c, key, expectedValue)
}

func tlog(format string, a ...any) {
	format = "[TEST] " + format
	log.Printf(format, a...)
}

// harnessSnapshots подсчитывает успешные вызовы EnableManagedRetention
// для хранилища снимков в памяти. Счётчик сохраняется при перезапуске узла.
type harnessSnapshots struct {
	*store.InmemSnapshot
	enabled atomic.Int64
}

func (s *harnessSnapshots) EnableManagedRetention() error {
	if err := s.InmemSnapshot.EnableManagedRetention(); err != nil {
		return err
	}
	s.enabled.Add(1)
	return nil
}
