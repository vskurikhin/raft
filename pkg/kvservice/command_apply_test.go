package kvservice

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/api"
)

// TestCorruptCommandApplyFutureAndHTTP проверяет, что повреждённые байты
// KVC1, поданные через Apply, фиксируются без ошибки Raft, возвращают
// errCorruptCommand в Response, не меняют DataStore, следующая валидная
// команда применяется, а HTTP-операции продолжают работать.
func TestCorruptCommandApplyFutureAndHTTP(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()

	kvs := newSingleNodeKVService(t)
	defer kvs.Shutdown()
	if err := kvs.ServeHTTP("127.0.0.1:0"); err != nil {
		t.Fatalf("ServeHTTP: %v", err)
	}
	waitForHTTPReady(t, kvs.GetHTTPListenAddr())
	waitForKVLeader(t, []*KVService{kvs})

	corrupt := []byte("KVC1\x01\x02\x00\x00broken-payload")
	fut := kvs.rs.Apply(corrupt, 5*time.Second)
	if err := fut.Error(); err != nil {
		t.Fatalf("Raft error for corrupt command: %v", err)
	}
	resp := fut.Response()
	if resp == nil {
		t.Fatal("Response is nil for corrupt command")
	}
	err, ok := resp.(error)
	if !ok {
		t.Fatalf("Response type = %T, want error", resp)
	}
	if !errors.Is(err, errCorruptCommand) {
		t.Fatalf("Response error = %v, want errCorruptCommand", err)
	}

	// DataStore не изменилась повреждённой записью.
	if _, found := kvs.ds.Get("healthy"); found {
		t.Fatal("DataStore changed by corrupt command")
	}

	// Следующая валидная команда применяется.
	valid, err := EncodeCommand(Command{Kind: CommandPut, ID: 1, Key: "healthy", Value: "yes"})
	if err != nil {
		t.Fatalf("EncodeCommand: %v", err)
	}
	fut2 := kvs.rs.Apply(valid, 5*time.Second)
	if err := fut2.Error(); err != nil {
		t.Fatalf("Raft error for valid command: %v", err)
	}
	cmd, ok := fut2.Response().(Command)
	if !ok {
		t.Fatalf("Response type = %T, want Command", fut2.Response())
	}
	if cmd.Kind != CommandPut || cmd.ResultFound {
		t.Fatalf("unexpected valid response: %+v", cmd)
	}

	// HTTP-операция после повреждённой записи работает.
	addr := kvs.GetHTTPListenAddr()
	putResp := httpPut(t, addr, "http", "value")
	wantPut := api.PutResponse{RespStatus: api.StatusOK, KeyFound: false, PrevValue: ""}
	if putResp != wantPut {
		t.Fatalf("HTTP PUT response = %+v, want %+v", putResp, wantPut)
	}
	getResp := httpGet(t, addr, "http")
	wantGet := api.GetResponse{RespStatus: api.StatusOK, KeyFound: true, Value: "value"}
	if getResp != wantGet {
		t.Fatalf("HTTP GET response = %+v, want %+v", getResp, wantGet)
	}
}

// TestApplyBatchBadThenGood проверяет, что ApplyBatch обрабатывает
// повреждённую запись как результат errCorruptCommand, а следующая запись
// в том же batch применяется.
func TestApplyBatchBadThenGood(t *testing.T) {
	kvs := &KVService{ds: NewDataStore()}
	corrupt := []byte("KVC1\x01\x02\x00\x00broken-payload")
	valid, err := EncodeCommand(Command{Kind: CommandPut, ID: 1, Key: "good", Value: "value"})
	if err != nil {
		t.Fatalf("EncodeCommand: %v", err)
	}

	batch := []*raft.LogEntry{
		{Index: 1, Term: 1, Type: raft.LogCommand, Data: corrupt},
		{Index: 2, Term: 1, Type: raft.LogCommand, Data: valid},
	}
	results := kvs.ApplyBatch(batch)
	if len(results) != 2 {
		t.Fatalf("results len = %d, want 2", len(results))
	}
	if results[0] == nil {
		t.Fatal("result[0] is nil")
	}
	err0, ok := results[0].(error)
	if !ok || !errors.Is(err0, errCorruptCommand) {
		t.Fatalf("result[0] = %v, want errCorruptCommand", results[0])
	}
	cmd1, ok := results[1].(Command)
	if !ok || cmd1.Kind != CommandPut {
		t.Fatalf("result[1] = %v, want Command Put", results[1])
	}
	if _, found := kvs.ds.Get("good"); !found {
		t.Fatal("good command was not applied")
	}
}

// TestApplyCopyOwnership проверяет, что после возврата Apply изменение
// клиентского буфера не затрагивает FSM/журнал.
func TestApplyCopyOwnership(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()

	kvs := newSingleNodeKVService(t)
	defer kvs.Shutdown()
	waitForKVLeader(t, []*KVService{kvs})

	valid, err := EncodeCommand(Command{Kind: CommandPut, ID: 1, Key: "owned", Value: "original"})
	if err != nil {
		t.Fatalf("EncodeCommand: %v", err)
	}
	fut := kvs.rs.Apply(valid, 5*time.Second)
	// Изменяем буфер сразу после возврата Apply.
	valid[0] = 'X'
	if err := fut.Error(); err != nil {
		t.Fatalf("Raft error: %v", err)
	}
	if value, found := kvs.ds.Get("owned"); !found || value != "original" {
		t.Fatalf("DataStore = %q %v, want original true", value, found)
	}
}

// TestCorruptCommandLogsOnLeaderAndFollower проверяет при AC2, что
// безусловная строка "kvservice: corrupt command index=... term=... reason=..."
// появляется при trace=0 на каждом узле, применившем повреждённую запись:
// лидер и оба ведомых пишут строку с верными индексом, термом записи и
// причиной декодера, без payload. Повреждение — защитный сценарий:
// производственный инвариант «одна сборка на кластер» исключает посторонние
// байты в зафиксированной записи; соседний реалистичный сценарий HTTP→valid
// KVC1 проверяется TestCorruptCommandApplyFutureAndHTTP.
func TestCorruptCommandLogsOnLeaderAndFollower(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()

	var logBuf bytes.Buffer
	prev := log.Default().Writer()
	log.Default().SetOutput(&logBuf)
	defer func() { log.Default().SetOutput(prev) }()

	nodes, storages, ready, cleanup := newThreeNodeKVCluster(t)
	defer cleanup()
	close(ready)

	leaderID := waitForKVLeader(t, nodes)

	corrupt := []byte("KVC1\x01\x02\x00\x00broken-payload")
	fut := nodes[leaderID].rs.Apply(corrupt, 5*time.Second)
	if err := fut.Error(); err != nil {
		t.Fatalf("Raft error: %v", err)
	}
	// Валидная команда следом: её применение на всех узлах доказывает, что
	// каждый узел прошёл повреждённую запись и FSM продолжила работу.
	valid, err := EncodeCommand(Command{Kind: CommandPut, ID: 1, Key: "healthy", Value: "yes"})
	if err != nil {
		t.Fatalf("EncodeCommand: %v", err)
	}
	fut2 := nodes[leaderID].rs.Apply(valid, 5*time.Second)
	if err := fut2.Error(); err != nil {
		t.Fatalf("Raft error: %v", err)
	}
	waitFor(t, "the valid command on all nodes", func() bool {
		return storedOnAll(nodes, "healthy", "yes")
	})

	// Индекс и терм повреждённой записи берутся из журнала лидера.
	entries, err := storages[leaderID].LoadLog()
	if err != nil {
		t.Fatalf("LoadLog: %v", err)
	}
	var idx, term int
	for _, e := range entries {
		if e.Type == raft.LogCommand && bytes.Equal(e.Data, corrupt) {
			idx, term = e.Index, e.Term
		}
	}
	if idx == 0 {
		t.Fatal("corrupt entry not found in the leader log")
	}
	_, decodeErr := DecodeCommand(corrupt)
	if decodeErr == nil {
		t.Fatal("DecodeCommand accepted corrupt bytes")
	}
	wantLine := fmt.Sprintf("kvservice: corrupt command index=%d term=%d reason=%v", idx, term, decodeErr)

	cleanup()
	logged := logBuf.String()
	if got := strings.Count(logged, wantLine); got != 3 {
		t.Fatalf("corrupt command log count = %d, want 3 (leader + 2 followers); want line %q; log:\n%s", got, wantLine, logged)
	}
	if strings.Contains(logged, "broken-payload") {
		t.Fatal("log contains payload")
	}
}

// waitForHTTPReady ждёт, пока /verifyleader/ начнёт отвечать.
// Прокси отключён, чтобы запросы к 127.0.0.1 не уходили во внешний
// посредник, настроенный в окружении CI/разработки.
func waitForHTTPReady(t *testing.T, addr string) {
	t.Helper()
	client := &http.Client{
		Timeout:   200 * time.Millisecond,
		Transport: &http.Transport{Proxy: nil},
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get("http://" + addr + "/verifyleader/")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("HTTP not ready at %s", addr)
}

// httpPut отправляет HTTP PUT и возвращает структурированный ответ.
func httpPut(t *testing.T, addr, key, value string) api.PutResponse {
	t.Helper()
	body, _ := json.Marshal(api.PutRequest{Key: key, Value: value})
	resp := httpRequest(t, addr, "POST", "/put/", body)
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT HTTP %d", resp.StatusCode)
	}
	var pr api.PutResponse
	if err := json.NewDecoder(resp.Body).Decode(&pr); err != nil {
		t.Fatalf("decode PUT: %v", err)
	}
	return pr
}

// httpGet отправляет HTTP GET и возвращает структурированный ответ.
func httpGet(t *testing.T, addr, key string) api.GetResponse {
	t.Helper()
	body, _ := json.Marshal(api.GetRequest{Key: key})
	resp := httpRequest(t, addr, "POST", "/get/", body)
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET HTTP %d", resp.StatusCode)
	}
	var gr api.GetResponse
	if err := json.NewDecoder(resp.Body).Decode(&gr); err != nil {
		t.Fatalf("decode GET: %v", err)
	}
	return gr
}

// httpRequest выполняет HTTP-запрос к KVService.
// Прокси отключён, чтобы запросы к 127.0.0.1 не уходили во внешний
// посредник, настроенный в окружении CI/разработки.
func httpRequest(t *testing.T, addr, method, path string, body []byte) *http.Response {
	t.Helper()
	client := &http.Client{
		Timeout:   5 * time.Second,
		Transport: &http.Transport{Proxy: nil},
	}
	url := fmt.Sprintf("http://%s%s", addr, path)
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("request %s: %v", path, err)
	}
	return resp
}
