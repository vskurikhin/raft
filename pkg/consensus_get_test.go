package pkg

import (
	"testing"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/api"
)

// TestGetOnLeaderReturnsValue проверяет ответы лидера на POST /get/.
// Для существующего ключа ожидаются KeyFound=true и записанное значение,
// для отсутствующего — KeyFound=false и пустая строка. В обоих случаях
// статус ответа должен быть StatusOK.
func TestGetOnLeaderReturnsValue(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	lid := h.CheckSingleLeader()
	addr := h.ServiceAddr(lid)

	var putResp api.PutResponse
	postJSON(t, addr, "/put/", api.PutRequest{Key: "llave", Value: "cosa"}, &putResp)
	if putResp.RespStatus != api.StatusOK || putResp.KeyFound || putResp.PrevValue != "" {
		t.Fatalf("put before get = %+v, want StatusOK/not found/\"\"", putResp)
	}

	var present api.GetResponse
	postJSON(t, addr, "/get/", api.GetRequest{Key: "llave"}, &present)
	if present.RespStatus != api.StatusOK || !present.KeyFound || present.Value != "cosa" {
		t.Fatalf("consensus get of existing key = %+v, want StatusOK/found/\"cosa\"", present)
	}

	var missing api.GetResponse
	postJSON(t, addr, "/get/", api.GetRequest{Key: "ausente"}, &missing)
	if missing.RespStatus != api.StatusOK || missing.KeyFound || missing.Value != "" {
		t.Fatalf("consensus get of missing key = %+v, want StatusOK/not found/\"\"", missing)
	}
}

// TestGetToFollowerReportsNotLeader проверяет, что ведомый отвечает
// на POST /get/ со статусом StatusNotLeader.
func TestGetToFollowerReportsNotLeader(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	lid := h.CheckSingleLeader()
	follower := (lid + 1) % 3
	addr := h.ServiceAddr(follower)

	var getResp api.GetResponse
	postJSON(t, addr, "/get/", api.GetRequest{Key: "k"}, &getResp)
	if getResp.RespStatus != api.StatusNotLeader {
		t.Fatalf("consensus get to follower status = %v, want %v", getResp.RespStatus, api.StatusNotLeader)
	}
}
