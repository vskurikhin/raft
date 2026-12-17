package kvservice

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/api"
	"github.com/vskurikhin/raft/pkg/raft/store"
	"github.com/vskurikhin/raft/pkg/raft/transp"
)

// newSingleNodeKVService создаёт один узел KVService без соседей.
func newSingleNodeKVService(t *testing.T) *KVService {
	t.Helper()
	transport, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{}, 0)
	if err != nil {
		t.Fatalf("transport: %v", err)
	}
	ready := make(chan any)
	close(ready)
	return newAtomicKVTest(t, &Config{
		Config: raft.Config{
			ServerID:  1,
			PeerIds:   nil,
			Storage:   store.NewMapStorage(),
			Transport: transport,
		},
	}, ready)
}

// newThreeNodeKVCluster создаёт три KVService, соединённых друг с другом,
// и возвращает узлы, их хранилища, канал уведомления и функцию очистки.
func newThreeNodeKVCluster(t *testing.T) ([]*KVService, []*store.MapStorage, chan any, func()) {
	t.Helper()
	n := 3
	nodes := make([]*KVService, n)
	storages := make([]*store.MapStorage, n)
	transports := make([]*transp.TCPTransport, n)
	ready := make(chan any)

	for i := 0; i < n; i++ {
		transport, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{}, 0)
		if err != nil {
			t.Fatalf("transport %d: %v", i, err)
		}
		transports[i] = transport
		peerIds := make([]int, 0, n-1)
		for p := 0; p < n; p++ {
			if p != i {
				peerIds = append(peerIds, p)
			}
		}
		storages[i] = store.NewMapStorage()
		nodes[i] = newAtomicKVTest(t, &Config{
			Config: raft.Config{
				ServerID:  i,
				PeerIds:   peerIds,
				Storage:   storages[i],
				Transport: transport,
			},
		}, ready)
	}
	for i := 0; i < n; i++ {
		for j := 0; j < n; j++ {
			if i != j {
				rpcAddr, err := net.ResolveTCPAddr("tcp", string(transports[j].LocalAddr()))
				if err != nil {
					t.Fatalf("resolve %d: %v", j, err)
				}
				if err := nodes[i].ConnectToRaftPeer(j, rpcAddr); err != nil {
					t.Fatalf("connect %d->%d: %v", i, j, err)
				}
			}
		}
	}
	cleanup := func() {
		for _, n := range nodes {
			n.Shutdown()
		}
		for _, tr := range transports {
			tr.Close()
		}
	}
	return nodes, storages, ready, cleanup
}

// waitForKVLeader ждёт единственного лидера среди узлов.
func waitForKVLeader(t *testing.T, nodes []*KVService) int {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		leader := -1
		multiple := false
		for _, n := range nodes {
			if n.IsLeader() {
				if leader >= 0 {
					multiple = true
					break
				}
				leader = n.id
			}
		}
		if !multiple && leader >= 0 {
			return leader
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("no single leader")
	return -1
}

// waitFor повторяет проверку, пока cond не вернёт true.
// Если через 15 секунд условие всё ещё не выполнено, тест завершается с ошибкой.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// storedOnAll сообщает, что каждый узел применил значение value ключа key.
func storedOnAll(nodes []*KVService, key, value string) bool {
	for _, kvs := range nodes {
		if v, ok := kvs.ds.Get(key); !ok || v != value {
			return false
		}
	}
	return true
}

// isolateStage4Node разрывает связь узла i со всеми в обе стороны.
func isolateStage4Node(t *testing.T, nodes []*KVService, i int) {
	t.Helper()
	nodes[i].DisconnectFromAllRaftPeers()
	for j, kvs := range nodes {
		if j != i {
			if err := kvs.DisconnectFromRaftPeer(i); err != nil {
				t.Fatalf("DisconnectFromRaftPeer(%d->%d): %v", j, i, err)
			}
		}
	}
}

// linkStage4Nodes соединяет узлы i и j в обе стороны.
func linkStage4Nodes(t *testing.T, nodes []*KVService, i, j int) {
	t.Helper()
	if err := nodes[i].ConnectToRaftPeer(j, nodes[j].GetRaftListenAddr()); err != nil {
		t.Fatalf("ConnectToRaftPeer(%d->%d): %v", i, j, err)
	}
	if err := nodes[j].ConnectToRaftPeer(i, nodes[i].GetRaftListenAddr()); err != nil {
		t.Fatalf("ConnectToRaftPeer(%d->%d): %v", j, i, err)
	}
}

// postJSON вызывает обработчик узла напрямую и декодирует ответ.
func postJSON(t *testing.T, handler http.HandlerFunc, path string, req, resp any) {
	t.Helper()
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	r := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	handler(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("%s HTTP %d: %s", path, w.Code, w.Body.String())
	}
	if err := json.NewDecoder(w.Result().Body).Decode(resp); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
}

// putOK вызывает handlePut с запросом POST /put/ и возвращает ответ.
// Для успеха требуются код HTTP 200 и статус api.StatusOK в теле ответа.
func putOK(t *testing.T, kvs *KVService, key, value string) api.PutResponse {
	t.Helper()
	var resp api.PutResponse
	postJSON(t, kvs.handlePut, "/put/", api.PutRequest{Key: key, Value: value}, &resp)
	if resp.RespStatus != api.StatusOK {
		t.Fatalf("PUT %s: %+v", key, resp)
	}
	return resp
}

// fileNode — узел кластера на FileStorage и FileSnapshot в каталоге dir.
type fileNode struct {
	dir     string
	storage *store.FileStorage
	snaps   *store.FileSnapshot
}

// fileCluster — кластер KVService на файловых хранилищах.
type fileCluster struct {
	nodes      []*KVService
	fileNodes  []*fileNode
	transports []*transp.TCPTransport
}

// startFileCluster запускает (или перезапускает) узлы на каталогах nodes.
func startFileCluster(t *testing.T, nodes []*fileNode) *fileCluster {
	t.Helper()
	n := len(nodes)
	c := &fileCluster{nodes: make([]*KVService, n), fileNodes: nodes, transports: make([]*transp.TCPTransport, n)}
	ready := make(chan any)
	for i, node := range nodes {
		peerIds := make([]int, 0, n-1)
		for p := 0; p < n; p++ {
			if p != i {
				peerIds = append(peerIds, p)
			}
		}
		node.storage = store.NewFileStorage(node.dir)
		snaps, err := store.NewFileSnapshot(node.dir, 2)
		if err != nil {
			t.Fatalf("NewFileSnapshot: %v", err)
		}
		node.snaps = snaps
		transport, err := transp.NewTCPTransport("127.0.0.1:0", transp.TCPTimeouts{}, 0)
		if err != nil {
			t.Fatalf("transport %d: %v", i, err)
		}
		c.transports[i] = transport
		c.nodes[i] = newAtomicKVTest(t, &Config{
			Config: raft.Config{
				ServerID:             i,
				PeerIds:              peerIds,
				Storage:              node.storage,
				SnapshotStore:        snaps,
				RequireAtomicStorage: true,
				SnapshotThreshold:    64,
				SnapshotInterval:     50 * time.Millisecond,
				Transport:            transport,
			},
		}, ready)
	}
	for i := range n {
		for j := range n {
			if i != j {
				if err := c.nodes[i].ConnectToRaftPeer(j, c.nodes[j].GetRaftListenAddr()); err != nil {
					t.Fatalf("ConnectToRaftPeer(%d->%d): %v", i, j, err)
				}
			}
		}
	}
	close(ready)
	return c
}

// shutdown останавливает узлы кластера и закрывает транспорты.
func (c *fileCluster) shutdown(t *testing.T) {
	for _, kvs := range c.nodes {
		kvs.DisconnectFromAllRaftPeers()
	}
	for i, kvs := range c.nodes {
		if err := kvs.Shutdown(); err != nil {
			t.Errorf("Shutdown(%d): %v", i, err)
		}
	}
	for _, tr := range c.transports {
		tr.Close()
	}
}

// isolate разрывает связь узла i со всеми в обе стороны.
func (c *fileCluster) isolate(t *testing.T, i int) {
	t.Helper()
	isolateStage4Node(t, c.nodes, i)
}

// link соединяет узлы i и j в обе стороны.
func (c *fileCluster) link(t *testing.T, i, j int) {
	t.Helper()
	linkStage4Nodes(t, c.nodes, i, j)
}

// leaderIndex ждёт единственного лидера и возвращает его индекс.
func (c *fileCluster) leaderIndex(t *testing.T) int {
	t.Helper()
	return waitForKVLeader(t, c.nodes)
}

// otherLeader ждёт лидера среди узлов, кроме old (-1 — любой лидер).
func (c *fileCluster) otherLeader(t *testing.T, old int) int {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		for i, kvs := range c.nodes {
			if i != old && kvs.IsLeader() {
				return i
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("no leader besides %d", old)
	return -1
}
