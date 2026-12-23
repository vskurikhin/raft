package pkg

import (
	"context"
	"reflect"
	"testing"

	"github.com/fortytw2/leaktest"
	"github.com/vskurikhin/raft"
	"github.com/vskurikhin/raft/pkg/api"
)

// TestDeleteOnLeaderRemovesKey проверяет удаление ключа на лидере.
// После записи через POST /put/ запрос POST /delete/ должен вернуть
// StatusOK, KeyFound=true и прежнее значение в PrevValue. Следующий
// запрос POST /get/ должен вернуть StatusOK, KeyFound=false и пустое значение.
func TestDeleteOnLeaderRemovesKey(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	lid := h.CheckSingleLeader()
	addr := h.ServiceAddr(lid)

	var putResp api.PutResponse
	postJSON(t, addr, "/put/", api.PutRequest{Key: "k", Value: "v"}, &putResp)
	if putResp.RespStatus != api.StatusOK || putResp.KeyFound || putResp.PrevValue != "" {
		t.Fatalf("put before delete = %+v, want StatusOK/not found/\"\"", putResp)
	}

	var delResp api.DeleteResponse
	postJSON(t, addr, "/delete/", api.DeleteRequest{Key: "k"}, &delResp)
	if delResp.RespStatus != api.StatusOK || !delResp.KeyFound || delResp.PrevValue != "v" {
		t.Fatalf("delete of existing key = %+v, want StatusOK/found/\"v\"", delResp)
	}

	var getResp api.GetResponse
	postJSON(t, addr, "/get/", api.GetRequest{Key: "k"}, &getResp)
	if getResp.RespStatus != api.StatusOK || getResp.KeyFound || getResp.Value != "" {
		t.Fatalf("get after delete = %+v, want StatusOK/not found/\"\"", getResp)
	}
}

// TestDeleteMissingKeyIdempotent проверяет, что два запроса POST /delete/
// для отсутствующего ключа дают одинаковый ответ со статусом StatusOK,
// признаком KeyFound=false и пустым полем PrevValue.
func TestDeleteMissingKeyIdempotent(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	lid := h.CheckSingleLeader()
	addr := h.ServiceAddr(lid)

	var first api.DeleteResponse
	postJSON(t, addr, "/delete/", api.DeleteRequest{Key: "ausente"}, &first)
	if first.RespStatus != api.StatusOK || first.KeyFound || first.PrevValue != "" {
		t.Fatalf("first delete of missing key = %+v, want StatusOK/not found/\"\"", first)
	}

	var second api.DeleteResponse
	postJSON(t, addr, "/delete/", api.DeleteRequest{Key: "ausente"}, &second)
	if !reflect.DeepEqual(first, second) {
		t.Fatalf("second delete differs from first: first=%+v second=%+v", first, second)
	}
	if second.RespStatus != api.StatusOK || second.KeyFound || second.PrevValue != "" {
		t.Fatalf("second delete of missing key = %+v, want StatusOK/not found/\"\"", second)
	}
}

// TestDeleteToFollowerReportsNotLeader проверяет, что ведомый отвечает
// на POST /delete/ со статусом StatusNotLeader.
func TestDeleteToFollowerReportsNotLeader(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	lid := h.CheckSingleLeader()
	follower := (lid + 1) % 3
	addr := h.ServiceAddr(follower)

	var delResp api.DeleteResponse
	postJSON(t, addr, "/delete/", api.DeleteRequest{Key: "k"}, &delResp)
	if delResp.RespStatus != api.StatusNotLeader {
		t.Errorf("DELETE to follower status = %v, want %v", delResp.RespStatus, api.StatusNotLeader)
	}
}

// TestBasicPutDeleteSingleClient проверяет запись и удаление ключа одним
// клиентом. После удаления WeakGet и ConsensusGet должны сообщить об отсутствии
// ключа, а повторное удаление должно завершиться без ошибки.
func TestBasicPutDeleteSingleClient(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	lid := h.CheckSingleLeader()
	client := h.NewClientSingleService(lid)

	// Ключ кладётся, затем удаляется тем же клиентом.
	h.CheckPut(client, "k", "v")
	h.CheckDelete(client, "k")

	// После удаления чтение ключа слабым и строгим путём не находит его.
	h.CheckWeakGetNotFound(client, "k")
	h.CheckGetNotFound(client, "k")

	// Повторное удаление отсутствующего ключа — успех без ошибки.
	h.CheckDelete(client, "k")
}

// TestDeleteMissingKeyIdempotentViaClient проверяет, что при двух удалениях
// отсутствующего ключа клиент оба раза возвращает ("", false, nil).
func TestDeleteMissingKeyIdempotentViaClient(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	lid := h.CheckSingleLeader()
	client := h.NewClientSingleService(lid)

	ctx, cancel := context.WithTimeout(h.ctx, _clientOpTimeout)
	defer cancel()

	firstPrev, firstFound, err := client.Delete(ctx, "ausente")
	if err != nil {
		t.Fatalf("first delete of missing key: %v", err)
	}
	if firstPrev != "" || firstFound {
		t.Errorf("first delete = (%q, %v); want (\"\", false)", firstPrev, firstFound)
	}

	secondPrev, secondFound, err := client.Delete(ctx, "ausente")
	if err != nil {
		t.Fatalf("second delete of missing key: %v", err)
	}
	if secondPrev != "" || secondFound {
		t.Errorf("second delete = (%q, %v); want (\"\", false)", secondPrev, secondFound)
	}
	if firstPrev != secondPrev || firstFound != secondFound {
		t.Errorf("second delete differs from first: first=(%q, %v) second=(%q, %v)",
			firstPrev, firstFound, secondPrev, secondFound)
	}
}

// TestDeleteToFollowerTimesOutThenLeaderSucceeds проверяет, что при обращении
// только к ведомому время ожидания Delete истекает. Затем клиент лидера
// успешно удаляет ключ и получает прежнее значение и признак наличия ключа.
func TestDeleteToFollowerTimesOutThenLeaderSucceeds(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	lid := h.CheckSingleLeader()
	leaderClient := h.NewClientSingleService(lid)

	// Ключ кладётся обычным клиентом (до изоляции не требуется —
	// достаточно лидера).
	h.CheckPut(leaderClient, "k", "v")

	// Клиент, направленный только на ведомого, зацикливается на
	// StatusNotLeader и завершается по тайм-ауту контекста.
	follower := (lid + 1) % 3
	fc := h.NewClientSingleService(follower)
	h.CheckDeleteTimesOut(fc, "k")

	// Затем обычный клиент успешно удаляет ключ: ответ несёт прежнее
	// значение и признак его существования до удаления.
	ctx, cancel := context.WithTimeout(h.ctx, _clientOpTimeout)
	defer cancel()
	prev, found, err := leaderClient.Delete(ctx, "k")
	if err != nil {
		t.Fatalf("delete on leader: %v", err)
	}
	if prev != "v" || !found {
		t.Errorf("delete = (%q, %v); want (\"v\", true)", prev, found)
	}
}

// TestPutDeleteGetDifferentClients проверяет, что после записи ключа
// одним клиентом и удаления другим третий клиент при слабом чтении
// получает признак отсутствия ключа.
func TestPutDeleteGetDifferentClients(t *testing.T) {
	defer leaktest.CheckTimeout(t, raft.LeaktestBudget)()

	h := NewHarness(t, 3)
	defer h.Shutdown()

	lid := h.CheckSingleLeader()

	// put одним клиентом.
	putClient := h.NewClientSingleService(lid)
	h.CheckPut(putClient, "k", "v")

	// delete другим клиентом.
	delClient := h.NewClientSingleService(lid)
	h.CheckDelete(delClient, "k")

	// weak-get третьим клиентом: ключ отсутствует.
	getClient := h.NewClientSingleService(lid)
	h.CheckWeakGetNotFound(getClient, "k")
}
